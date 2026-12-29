#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/buffer/buffer.h>
#include <ydb/core/kqp/common/kqp_shard_meta.h>
#include <ydb/core/kqp/common/simple/kqp_event_ids.h>
#include <ydb/core/kqp/runtime/kqp_lock_logging.h>
#include <ydb/core/kqp/runtime/kqp_write_actor.h>
#include <ydb/core/kqp/runtime/kqp_write_actor_settings.h>
#include <ydb/core/kqp/runtime/kqp_write_table.h>
#include <ydb/core/kqp/runtime/kqp_write_stats.h>
#include <ydb/core/kqp/runtime/kqp_write_tasks_planner.h>
#include <ydb/core/protos/kqp_physical.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/protos/kqp_physical_types.pb.h>
#include <ydb/core/protos/kqp_table_sink.pb.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/data_events/payload_helper.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/mon.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/testlib/helpers.h>

#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/public/issue/protos/issue_id.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>

#include <functional>
#include <limits>

namespace NKikimr::NKqp {
namespace {

using namespace NActors;
using namespace NMiniKQL;
using namespace NYql::NDq;

constexpr ui64 ShardId = 1001001;
const TTableId TableId(1, 2, 3);
constexpr ui64 ReplacementShardId = ShardId + 1;
constexpr ui64 OtherShardId = ShardId + 2;

enum class ETableKind { Column, Row };
using THashSharding = NKikimrSchemeOp::TColumnTableSharding::THashSharding;
// Each partition has an exclusive upper key bound; Nothing() denotes +infinity.
using TPartitions = TVector<std::pair<ui64, TMaybe<ui64>>>;

NKikimrKqp::TKqpTableSinkSettings MakeSettings(ETableKind kind = ETableKind::Column) {
    NKikimrKqp::TKqpTableSinkSettings settings;
    settings.SetDatabase("/Root");
    settings.MutableTable()->SetOwnerId(TableId.PathId.OwnerId);
    settings.MutableTable()->SetTableId(TableId.PathId.LocalPathId);
    settings.MutableTable()->SetVersion(TableId.SchemaVersion);
    settings.MutableTable()->SetPath("/Root/Table");
    settings.SetType(NKikimrKqp::TKqpTableSinkSettings::MODE_UPSERT);
    settings.SetInconsistentTx(true);
    settings.SetIsOlap(kind == ETableKind::Column);
    settings.SetEnableStreamWrite(true);

    auto* key = settings.AddColumns();
    key->SetId(1);
    key->SetName("key");
    key->SetTypeId(NScheme::NTypeIds::Uint64);
    *settings.AddKeyColumns() = *key;
    auto* value = settings.AddColumns();
    value->SetId(2);
    value->SetName("value");
    value->SetTypeId(NScheme::NTypeIds::String);
    settings.AddWriteIndexes(0);
    settings.AddWriteIndexes(1);
    return settings;
}

NYql::NDqProto::TCheckpoint MakeCheckpoint(ui64 id) {
    NYql::NDqProto::TCheckpoint checkpoint;
    checkpoint.SetGeneration(1);
    checkpoint.SetId(id);
    return checkpoint;
}

TUnboxedValueBatch MakeData(THolderFactory& holderFactory, const TVector<ui64>& keys, TStringBuf value = "value") {
    TUnboxedValueBatch batch;
    for (const auto key : keys) {
        NUdf::TUnboxedValue* items = nullptr;
        auto row = holderFactory.CreateDirectArrayHolder(2, items);
        items[0] = NUdf::TUnboxedValuePod(key);
        items[1] = MakeString(value);
        batch.emplace_back(std::move(row));
    }
    return batch;
}

struct TCallbacks : IDqComputeActorAsyncOutput::ICallbacks {
    ui64 Resumes = 0;
    TVector<ui64> SavedCheckpoints;
    TVector<ui64> ReturnedKeys;
    size_t ReturningRowLimit = std::numeric_limits<size_t>::max();
    bool Finished = false;
    NYql::NDqProto::StatusIds::StatusCode ErrorStatus = NYql::NDqProto::StatusIds::UNSPECIFIED;
    NYql::TIssues Errors;

    void ResumeExecution(EResumeSource) override {
        ++Resumes;
    }

    void OnAsyncOutputError(ui64, const NYql::TIssues& issues, NYql::NDqProto::StatusIds::StatusCode status) override {
        ErrorStatus = status;
        Errors.AddIssues(issues);
    }

    void OnAsyncOutputStateSaved(TSinkState&&, ui64, const NYql::NDqProto::TCheckpoint& checkpoint) override {
        SavedCheckpoints.push_back(checkpoint.GetId());
    }

    void OnAsyncOutputStateCommitted(ui64, const NYql::NDqProto::TCheckpoint&) override {}

    void OnAsyncOutputFinished(ui64) override {
        Finished = true;
    }
};

class TReturningKeys : public IDqOutputConsumer {
public:
    explicit TReturningKeys(TCallbacks& callbacks) : Callbacks(callbacks) {}

    EDqFillLevel GetFillLevel() const override {
        return Callbacks.ReturnedKeys.size() < Callbacks.ReturningRowLimit ? EDqFillLevel::NoLimit : EDqFillLevel::HardLimit;
    }
    void Consume(NUdf::TUnboxedValue&& value) override {
        UNIT_ASSERT(!Finished && GetFillLevel() == EDqFillLevel::NoLimit);
        Callbacks.ReturnedKeys.push_back(value.GetElement(0).Get<ui64>());
    }
    void WideConsume(NUdf::TUnboxedValue[], ui32) override { UNIT_FAIL("Unexpected wide output"); }
    void Consume(NYql::NDqProto::TCheckpoint&&) override { UNIT_FAIL("Unexpected checkpoint"); }
    void Consume(NYql::NDqProto::TWatermark&&) override { UNIT_FAIL("Unexpected watermark"); }
    void Flush() override {}
    void Finish() override { Finished = true; }
    bool IsFinished() const override { return Finished; }
    bool IsEarlyFinished() const override { return false; }

private:
    TCallbacks& Callbacks;
    bool Finished = false;
};

// Invoke the public sink interface from its owner's mailbox, as sync CA does.
class TSinkOwner : public TActorBootstrapped<TSinkOwner> {
public:
    using TAction = std::function<void(IDqComputeActorAsyncOutput&, THolderFactory&)>;

    struct TEvExecute : TEventLocal<TEvExecute, EventSpaceBegin(TEvents::ES_PRIVATE)> {
        TAction Action;

        explicit TEvExecute(TAction action)
            : Action(std::move(action))
        {}
    };

    TSinkOwner(TCallbacks& callbacks, ETableKind kind)
        : TSinkOwner(callbacks, MakeSettings(kind))
    {}

    TSinkOwner(TCallbacks& callbacks, NKikimrKqp::TKqpTableSinkSettings settings,
            TIntrusivePtr<TKqpCounters> counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>()),
            THashMap<TString, TString> taskParams = {})
        : Callbacks(callbacks)
        , Settings(std::move(settings))
        , Counters(std::move(counters))
        , TaskParams(std::move(taskParams))
        , Alloc(std::make_shared<TScopedAlloc>(__LOCATION__))
        , MemoryInfo("KqpDirectWriteActorTest")
        , HolderFactory(Alloc->Ref(), MemoryInfo)
        , TypeEnv(*Alloc)
    {
        Alloc->Release();
    }

    ~TSinkOwner() {
        Alloc->Acquire();
    }

    void Bootstrap() {
        TGuard guard(*Alloc);
        auto factory = MakeIntrusive<TDqAsyncIoFactory>();
        RegisterKqpWriteActor(*factory, Counters);
        NYql::NDqProto::TTaskOutput output;
        const THashMap<TString, TString> params;
        IActor* actor;
        if (Settings.ReturningColumnsSize()) {
            output.MutableTransform()->SetType(TString(NYql::KqpTableSinkName));
            output.MutableTransform()->MutableSettings()->PackFrom(Settings);
            std::tie(Sink, actor) = factory->CreateDqOutputTransform({
                .OutputDesc = output,
                .OutputIndex = 0,
                .StatsLevel = TCollectStatsLevel::None,
                .TxId = ui64(1),
                .TaskId = 1,
                .TransformOutput = MakeIntrusive<TReturningKeys>(Callbacks),
                .Callback = &Callbacks,
                .SecureParams = params,
                .TaskParams = TaskParams,
                .TypeEnv = TypeEnv,
                .HolderFactory = HolderFactory,
                .Alloc = Alloc,
                .TraceId = {},
            });
        } else {
            output.MutableSink()->SetType(TString(NYql::KqpTableSinkName));
            output.MutableSink()->MutableSettings()->PackFrom(Settings);
            std::tie(Sink, actor) = factory->CreateDqSink({
                .OutputDesc = output,
                .OutputIndex = 0,
                .StatsLevel = TCollectStatsLevel::None,
                .TxId = ui64(1),
                .TaskId = 1,
                .Callback = &Callbacks,
                .SecureParams = params,
                .TaskParams = TaskParams,
                .TypeEnv = TypeEnv,
                .HolderFactory = HolderFactory,
                .Alloc = Alloc,
                .RandomProvider = nullptr,
                .TraceId = {},
                .TaskCounters = {},
                .HasCheckpoints = true,
            });
        }
        RegisterWithSameMailbox(actor);
        Become(&TSinkOwner::StateWork);
    }

private:
    STRICT_STFUNC(StateWork,
        hFunc(TEvExecute, Handle);
        hFunc(TEvents::TEvPoison, Handle);
    )

    void Handle(TEvExecute::TPtr& ev) {
        TGuard guard(*Alloc);
        ev->Get()->Action(*Sink, HolderFactory);
        Send(ev->Sender, NActors::NewEvent<TEvents::TEvWakeup>());
    }

    void Handle(TEvents::TEvPoison::TPtr& ev) {
        {
            TGuard guard(*Alloc);
            Sink->PassAway();
        }
        Send(ev->Sender, NActors::NewEvent<TEvents::TEvWakeup>());
        PassAway();
    }

    TCallbacks& Callbacks;
    const NKikimrKqp::TKqpTableSinkSettings Settings;
    TIntrusivePtr<TKqpCounters> Counters;
    const THashMap<TString, TString> TaskParams;
    std::shared_ptr<TScopedAlloc> Alloc;
    TMemoryUsageHolder MemoryInfo;
    THolderFactory HolderFactory;
    TTypeEnvironment TypeEnv;
    IDqComputeActorAsyncOutput* Sink = nullptr;
};

class TSinkFixture {
public:
    using TWrite = TEvPipeCache::TEvForward::TPtr;

    explicit TSinkFixture(ETableKind kind = ETableKind::Column, i64 memoryLimit = 64_MB,
            TPartitions partitions = {{ShardId, Nothing()}}, ui64 maxRetryResolvesPerShard = 5,
            bool enableStreamingQueriesCounters = false, THashMap<TString, TString> taskParams = {},
            TMaybe<THashSharding::EHashFunction> hashFunction = Nothing())
        : PreviousSettings(GetWriteActorSettings())
        , Kind(kind)
        , RowPartitions(std::move(partitions))
        , HashFunction(hashFunction)
    {
        auto settings = MakeIntrusive<TWriteActorSettings>(PreviousSettings);
        settings->InFlightMemoryLimitPerActorBytes = memoryLimit;
        settings->MaxWriteAttempts = 1;
        settings->MaxRetryResolvesPerShard = maxRetryResolvesPerShard;
        SetWriteActorSettings(settings);

        auto app = TAppPrepare();
        app.FeatureFlags.SetEnableStreamingQueriesCounters(enableStreamingQueriesCounters);
        Runtime.Initialize(app.Unwrap());
        Runtime.SetDispatchTimeout(TDuration::Seconds(5));
        Edge = Runtime.AllocateEdgeActor();
        SchemeCache = Runtime.AllocateEdgeActor();
        PipeCache = Runtime.AllocateEdgeActor();
        Runtime.RegisterService(MakeSchemeCacheID(), SchemeCache);
        Runtime.RegisterService(MakePipePerNodeCacheID(false), PipeCache);
        Owner = Runtime.Register(new TSinkOwner(Callbacks, MakeSettings(Kind), Counters, std::move(taskParams)));
        Resolve();
        UNIT_ASSERT_VALUES_EQUAL(Callbacks.Resumes, 1);
    }

    ~TSinkFixture() {
        Runtime.Send(Owner, Edge, new TEvents::TEvPoison());
        Runtime.GrabEdgeEvent<TEvents::TEvWakeup>(Edge);
        SetWriteActorSettings(MakeIntrusive<TWriteActorSettings>(PreviousSettings));
    }

    void Execute(TSinkOwner::TAction action = [](auto&, auto&) {}) {
        Runtime.Send(Owner, Edge, new TSinkOwner::TEvExecute(std::move(action)));
        UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvents::TEvWakeup>(Edge, TDuration::Seconds(1)));
        UNIT_ASSERT_C(Callbacks.Errors.Empty(), Callbacks.Errors.ToOneLineString());
    }

    void Write(ui64 key, TMaybe<NYql::NDqProto::TCheckpoint> checkpoint = Nothing(), bool finished = false) {
        Write(TVector<ui64>{key}, checkpoint, finished);
    }

    void Write(TVector<ui64> keys, TMaybe<NYql::NDqProto::TCheckpoint> checkpoint = Nothing(), bool finished = false) {
        Execute([=](auto& sink, auto& holderFactory) {
            sink.SendData(MakeData(holderFactory, keys), 0, checkpoint, finished);
        });
    }

    i64 GetFreeSpace() {
        i64 result = 0;
        Execute([&](auto& sink, auto&) { result = sink.GetFreeSpace(); });
        return result;
    }

    TWrite GrabWrite(ui64 expectedKey = 1, ui64 expectedShard = ShardId) {
        auto event = GrabWriteEvent();
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->TabletId, expectedShard);
        CheckRows(event, {expectedKey});
        return event;
    }

    THashMap<ui64, TWrite> GrabWrites(const THashMap<ui64, TVector<ui64>>& expected) {
        THashMap<ui64, TWrite> result;
        for (size_t i = 0; i < expected.size(); ++i) {
            auto event = GrabWriteEvent();
            const auto shardId = event->Get()->TabletId;
            UNIT_ASSERT_C(expected.contains(shardId), "Unexpected write to shard " << shardId);
            CheckRows(event, expected.at(shardId));
            UNIT_ASSERT(result.emplace(shardId, std::move(event)).second);
        }
        return result;
    }

    NMonitoring::TDynamicCounterPtr GetSinkCounters() const {
        return Counters->GetKqpCounters()->FindSubgroup("subsystem", "DqSinkTracker");
    }

    void AssertNoWrites() {
        Execute();
        UNIT_ASSERT_C(Runtime.CaptureMailboxEvents(PipeCache.Hint(), PipeCache.NodeId()).empty(),
            "Unexpected write: a surviving shard must keep its existing in-flight request");
    }

    void Acknowledge(const TWrite& write) {
        Runtime.Send(new IEventHandle(write->Sender, PipeCache,
            NEvents::TDataEvents::TEvWriteResult::BuildCompleted(write->Get()->TabletId).release(), 0, write->Cookie));
        Execute();
    }

    void SendWriteError(const TWrite& write, const NKikimrDataEvents::TEvWriteResult::EStatus& status) {
        Runtime.Send(new IEventHandle(write->Sender, PipeCache,
            NEvents::TDataEvents::TEvWriteResult::BuildError(
                write->Get()->TabletId, /*txId*/ 0, status, "Shard is overloaded").release(),
            0, write->Cookie));
    }

    void FailWrite(const TWrite& write, const NKikimrDataEvents::TEvWriteResult::EStatus& status) {
        SendWriteError(write, status);
        Execute();
    }

    void FailWriteTerminally(const TWrite& write, const NKikimrDataEvents::TEvWriteResult::EStatus& status) {
        SendWriteError(write, status);
        ExpectWriteError([](auto&, auto&) {}, "Expected the query to fail once the retry budget is exhausted");
    }

    void ExpectWriteError(TSinkOwner::TAction action, TStringBuf message) {
        Runtime.Send(Owner, Edge, new TSinkOwner::TEvExecute(std::move(action)));
        UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvents::TEvWakeup>(Edge, TDuration::Seconds(1)));
        UNIT_ASSERT_C(!Callbacks.Errors.Empty(), message);
        UNIT_ASSERT_C(Runtime.CaptureMailboxEvents(PipeCache.Hint(), PipeCache.NodeId()).empty(),
            "The failed writer must not send data to shards");
    }

    void FailWriteSubscribed(const TWrite& write) {
        const auto* sent = static_cast<NEvents::TDataEvents::TEvWrite*>(write->Get()->Ev.Get());
        // Mimics a DataShard probability rejection that acknowledges the writer's
        // overload subscription (TDataShard::SetOverloadSubscribed): the reply
        // carries the request cookie and the subscribed seqNo (which is one less
        // than the writer's next expected seqNo), so the sink must wait for
        // TEvOverloadReady instead of retrying on its own.
        auto result = NEvents::TDataEvents::TEvWriteResult::BuildError(
            write->Get()->TabletId, /*txId*/ 0, NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED,
            "Shard is overloaded");
        result->Record.SetOverloadSubscribed(sent->Record.GetOverloadSubscribe());
        Runtime.Send(new IEventHandle(write->Sender, PipeCache, result.release(), 0, write->Cookie));
        Execute();
    }

    void ShardReady(const TWrite& write) {
        const auto* sent = static_cast<NEvents::TDataEvents::TEvWrite*>(write->Get()->Ev.Get());
        // Mimics the shard's NotifyOverloadSubscribers for the acknowledged
        // subscription: TEvOverloadReady with the subscribed seqNo.
        Runtime.Send(new IEventHandle(write->Sender, Edge,
            new TEvDataShard::TEvOverloadReady(write->Get()->TabletId, sent->Record.GetOverloadSubscribe())));
        Execute();
    }

    void Retry(const TWrite& write, TPartitions partitions = {}) {
        if (!partitions.empty()) {
            UNIT_ASSERT(Kind == ETableKind::Row);
            RowPartitions = std::move(partitions);
        }
        // Exhaust the write budget through the normal retry path, without timers.
        Runtime.Send(write->Sender, PipeCache, new TEvPipeCache::TEvDeliveryProblem(write->Get()->TabletId, false));
        Resolve();
    }

    void Resolve() {
        if (Kind == ETableKind::Column) {
            ResolveColumnTable();
        } else {
            ResolveRowTable();
        }
        Execute();
    }

    TCallbacks Callbacks;

private:
    TWrite GrabWriteEvent() {
        auto event = Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(PipeCache, TDuration::Seconds(1));
        UNIT_ASSERT_C(event, "Checkpoint data was not sent to a shard");
        auto* write = dynamic_cast<NEvents::TDataEvents::TEvWrite*>(event->Get()->Ev.Get());
        UNIT_ASSERT(write);
        UNIT_ASSERT_VALUES_EQUAL(write->Record.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        UNIT_ASSERT_VALUES_EQUAL(write->Record.OperationsSize(), 1);
        return event;
    }

    void CheckRows(const TWrite& event, const TVector<ui64>& keys) {
        const auto& write = *static_cast<NEvents::TDataEvents::TEvWrite*>(event->Get()->Ev.Get());
        const auto& operation = write.Record.GetOperations(0);
        const NEvWrite::TPayloadReader<NEvents::TDataEvents::TEvWrite> reader(write);
        const auto payload = reader.GetDataFromPayload(operation.GetPayloadIndex());
        if (Kind == ETableKind::Column) {
            UNIT_ASSERT_VALUES_EQUAL(operation.GetPayloadFormat(), NKikimrDataEvents::FORMAT_ARROW);
            const auto schema = arrow::schema({arrow::field("key", arrow::uint64()), arrow::field("value", arrow::binary())});
            const auto batch = NArrow::DeserializeBatch(payload, schema);
            UNIT_ASSERT(batch);
            UNIT_ASSERT_VALUES_EQUAL(batch->num_rows(), keys.size());
            for (size_t i = 0; i < keys.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<const arrow::UInt64Array&>(*batch->column(0)).Value(i), keys[i]);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<const arrow::BinaryArray&>(*batch->column(1)).GetString(i), "value");
            }
        } else {
            UNIT_ASSERT_VALUES_EQUAL(operation.GetPayloadFormat(), NKikimrDataEvents::FORMAT_CELLVEC);
            const TSerializedCellMatrix cells(payload);
            UNIT_ASSERT_VALUES_EQUAL(cells.GetColCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(cells.GetRowCount(), keys.size());
            for (size_t i = 0; i < keys.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(cells.GetCell(i, 0).AsValue<ui64>(), keys[i]);
                UNIT_ASSERT_VALUES_EQUAL(cells.GetCell(i, 1).AsBuf(), "value");
            }
        }
    }

    void ResolveColumnTable() {
        auto event = Runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(SchemeCache, TDuration::Seconds(1));
        UNIT_ASSERT_C(event, "Expected the writer to resolve the column table");
        auto request = std::move(event->Get()->Request);
        UNIT_ASSERT_VALUES_EQUAL(request->ResultSet.size(), 1);
        auto& entry = request->ResultSet.front();
        entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
        entry.Kind = NSchemeCache::TSchemeCacheNavigate::KindColumnTable;
        entry.TableId = TableId;
        auto info = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TColumnTableInfo>();
        auto* schema = info->Description.MutableSchema();
        const auto settings = MakeSettings();
        for (const auto& column : settings.GetColumns()) {
            auto* description = schema->AddColumns();
            description->SetId(column.GetId());
            description->SetName(column.GetName());
            description->SetTypeId(column.GetTypeId());
        }
        schema->AddKeyColumnNames("key");
        auto* sharding = info->Description.MutableSharding();
        sharding->AddColumnShards(ShardId);
        sharding->MutableHashSharding()->AddColumns("key");
        if (HashFunction) {
            sharding->MutableHashSharding()->SetFunction(*HashFunction);
        }
        entry.ColumnTableInfo = std::move(info);
        Runtime.Send(event->Sender, SchemeCache, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(request));
    }

    void ResolveRowTable() {
        auto event = Runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(SchemeCache, TDuration::Seconds(1));
        UNIT_ASSERT_C(event, "Expected the writer to resolve DataShards");
        auto request = std::move(event->Get()->Request);
        UNIT_ASSERT_VALUES_EQUAL(request->ResultSet.size(), 1);
        TVector<TKeyDesc::TPartitionInfo> partitions;
        for (const auto& [shardId, endKey] : RowPartitions) {
            TKeyDesc::TPartitionInfo partition(shardId);
            partition.Range.ConstructInPlace();
            if (endKey) {
                partition.Range->EndKeyPrefix = TSerializedCellVec(TVector<TCell>{TCell::Make(*endKey)});
            }
            partitions.push_back(std::move(partition));
        }
        auto& entry = request->ResultSet.front();
        entry.Status = NSchemeCache::TSchemeCacheRequest::EStatus::OkData;
        entry.KeyDescription->Partitioning = std::make_shared<TPartitioning>(std::move(partitions));
        Runtime.Send(event->Sender, SchemeCache, new TEvTxProxySchemeCache::TEvResolveKeySetResult(request));
    }

    TIntrusivePtr<TKqpCounters> Counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>());
    const TWriteActorSettings PreviousSettings;
    const ETableKind Kind;
    TPartitions RowPartitions;
    const TMaybe<THashSharding::EHashFunction> HashFunction;
    TTestActorRuntime Runtime;
    TActorId Edge;
    TActorId SchemeCache;
    TActorId PipeCache;
    TActorId Owner;
};

class TBufferWriterBootstrap : public TActorBootstrapped<TBufferWriterBootstrap> {
public:
    TBufferWriterBootstrap(TKqpBufferWriterSettings settings, TActorId& writer)
        : Settings(std::move(settings))
        , Writer(writer)
    {}

    void Bootstrap() {
        const auto edge = Settings.SessionActorId;
        auto alloc = Settings.Alloc;
        TGuard guard(*alloc);
        Writer = Register(CreateKqpBufferWriterActor(std::move(Settings)));
        Send(edge, NActors::NewEvent<TEvents::TEvWakeup>());
        PassAway();
    }

private:
    TKqpBufferWriterSettings Settings;
    TActorId& Writer;
};

} // namespace

Y_UNIT_TEST_SUITE(KqpBufferWriteActor) {
    TActorId StartBufferWriter(TTestActorRuntime& runtime, TActorId edge, const IKqpTransactionManagerPtr& manager,
            std::shared_ptr<TScopedAlloc> alloc = {}) {
        if (!alloc) {
            alloc = std::make_shared<TScopedAlloc>(__LOCATION__);
            alloc->Release();
        }
        auto counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>());
        TActorId writer;
        runtime.Register(new TBufferWriterBootstrap({
            .SessionActorId = edge,
            .TxManager = manager,
            .Counters = counters,
            .TxProxyMon = counters->TxProxyMon,
            .Alloc = alloc,
        }, writer));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        return writer;
    }

    NKikimrKqp::TKqpTableSinkSettings MakeBufferSinkSettings(TTestActorRuntime& runtime, TActorId writer,
            NKqpProto::EIsolationLevel isolation) {
        auto settings = MakeSettings(ETableKind::Row);
        ActorIdToProto(writer, settings.MutableBufferActorId());
        settings.SetInconsistentTx(false);
        settings.SetLockTxId(17);
        settings.SetLockNodeId(runtime.GetNodeId());
        const bool readCommitted = isolation == NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW;
        UNIT_ASSERT(readCommitted || isolation == NKqpProto::ISOLATION_LEVEL_SERIALIZABLE);
        settings.SetLockMode(readCommitted ? NKikimrDataEvents::PESSIMISTIC_NONE : NKikimrDataEvents::OPTIMISTIC);
        // RC permits skipping its separate lock actor; Serializable uses optimistic locks on the write.
        settings.SetDisablePessimisticLocks(readCommitted);
        return settings;
    }

    enum class EOpenFrame { Returning, NonzeroPriority, BlockedInput };

    void SendBufferFrame(TTestActorRuntime& runtime, TActorId edge, TActorId owner, TVector<ui64> keys, bool close) {
        // Queue the frame behind the owner's bootstrap, even for the first send after Register().
        runtime.Send(owner, edge, new TSinkOwner::TEvExecute([=](auto& sink, auto& factory) {
            sink.SendData(MakeData(factory, keys), 0, Nothing(), close);
        }), 0, /*viaActorSystem=*/true);
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
    }

    auto CountBufferWriteResults(TTestActorRuntime& runtime, TActorId buffer, THashMap<TActorId, size_t>& counts) {
        return runtime.AddObserver([buffer, &counts](IEventHandle::TPtr& ev) {
            if (ev->Sender == buffer && ev->GetTypeRewrite() == TKqpEvents::EvBufferWriteResult) {
                ++counts[ev->Recipient];
            }
        });
    }

    void CheckProducerCanContinueWriting(EOpenFrame scenario) {
        const bool returning = scenario == EOpenFrame::Returning;
        const auto previous = GetWriteActorSettings();
        Y_DEFER { SetWriteActorSettings(MakeIntrusive<TWriteActorSettings>(previous)); };
        auto limits = MakeIntrusive<TWriteActorSettings>(previous);
        limits->MaxForwardedSize = 1;
        limits->InFlightMemoryLimitPerActorBytes = returning ? 1024 : 1;
        SetWriteActorSettings(limits);

        TCallbacks first, callbacks;
        TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        runtime.SetDispatchTimeout(TDuration::Seconds(5));
        const auto edge = runtime.AllocateEdgeActor();
        const auto pipe = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipe);
        TKeyDesc::TPartitionInfo partition(ShardId);
        partition.Range.ConstructInPlace();
        auto partitioning = std::make_shared<TPartitioning>(TVector<TKeyDesc::TPartitionInfo>{partition}, 1);
        auto manager = CreateKqpTransactionManager();
        manager->SetIsolationLevel(NKqpProto::ISOLATION_LEVEL_SERIALIZABLE);
        manager->SetTableMeta(TableId, {partitioning, {NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)}});
        const auto buffer = StartBufferWriter(runtime, edge, manager);
        auto settings = MakeBufferSinkSettings(runtime, buffer, manager->GetIsolationLevel());
        auto acknowledgeWrite = [&] {
            auto write = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipe);
            UNIT_ASSERT(write);
            UNIT_ASSERT_VALUES_EQUAL(write->Get()->TabletId, ShardId);
            runtime.Send(new IEventHandle(write->Sender, pipe,
                NEvents::TDataEvents::TEvWriteResult::BuildCompleted(ShardId).release(), 0, write->Cookie));
        };
        TActorId waiter;
        if (scenario == EOpenFrame::BlockedInput) {
            // Priority one fills the buffer before the owner of priority zero registers.
            settings.SetPriority(1);
            waiter = runtime.Register(new TSinkOwner(first, settings));
            SendBufferFrame(runtime, edge, waiter, {43}, false);
            settings.SetPriority(0);
        } else if (returning) {
            *settings.AddReturningColumns() = settings.GetColumns(0);
        } else {
            // Complete priority zero first. Only the open priority-one token owns data.
            const auto primer = runtime.Register(new TSinkOwner(first, settings));
            SendBufferFrame(runtime, edge, primer, {}, true);
            runtime.WaitFor("empty first sink", [&] { return first.Finished; });
            runtime.Send(primer, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
            settings.SetPriority(1);
        }
        const auto owner = runtime.Register(new TSinkOwner(callbacks, settings));
        SendBufferFrame(runtime, edge, owner, {42}, false);
        if (!returning) {
            acknowledgeWrite();
        }
        runtime.WaitFor("producer can continue writing", [&] { return callbacks.Resumes || !callbacks.Errors.Empty(); });
        UNIT_ASSERT_C(callbacks.Errors.Empty(), callbacks.Errors.ToOneLineString());
        if (returning) {
            const auto firstResume = callbacks.Resumes;
            SendBufferFrame(runtime, edge, owner, {43}, false);
            runtime.WaitFor("producer can continue writing after second RETURNING frame", [&] {
                return callbacks.Resumes > firstResume;
            });
        }
        if (waiter) {
            // The waiting producer's row alone exceeds the limit. Only the path owner can continue writing.
            UNIT_ASSERT_VALUES_EQUAL(first.Resumes, 0);
        }
        SendBufferFrame(runtime, edge, owner, {}, true);
        if (waiter) {
            acknowledgeWrite();
            runtime.WaitFor("producer can continue writing after acquiring the path", [&] {
                return first.Resumes || !first.Errors.Empty();
            });
            UNIT_ASSERT_C(first.Errors.Empty(), first.Errors.ToOneLineString());
            SendBufferFrame(runtime, edge, waiter, {}, true);
            runtime.WaitFor("second producer finished", [&] { return first.Finished; });
            runtime.Send(waiter, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        }
        runtime.WaitFor("final acknowledgement", [&] { return callbacks.Finished; });
        if (returning) {
            UNIT_ASSERT_VALUES_EQUAL(callbacks.ReturnedKeys, (TVector<ui64>{42, 43}));
        }
        runtime.Send(buffer, edge, new TEvKqpBuffer::TEvTerminate());
        runtime.Send(owner, edge, new TEvents::TEvPoison());
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
    }

    Y_UNIT_TEST(ReturningProducerCanContinueWritingBeforeClose) {
        CheckProducerCanContinueWriting(EOpenFrame::Returning);
    }

    Y_UNIT_TEST(ReturningProjectionDoesNotChargeWriteBuffer) {
        const auto previous = GetWriteActorSettings();
        Y_DEFER { SetWriteActorSettings(MakeIntrusive<TWriteActorSettings>(previous)); };
        auto limits = MakeIntrusive<TWriteActorSettings>(previous);
        limits->InFlightMemoryLimitPerActorBytes = 1;
        SetWriteActorSettings(limits);

        auto write = [](bool returning) {
            TCallbacks callbacks;
            TTestActorRuntime runtime;
            runtime.Initialize(TAppPrepare().Unwrap());
            runtime.SetDispatchTimeout(TDuration::Seconds(5));
            const auto edge = runtime.AllocateEdgeActor();
            const auto pipe = runtime.AllocateEdgeActor();
            runtime.RegisterService(MakePipePerNodeCacheID(false), pipe);
            TKeyDesc::TPartitionInfo partition(ShardId);
            partition.Range.ConstructInPlace();
            auto manager = CreateKqpTransactionManager();
            manager->SetIsolationLevel(NKqpProto::ISOLATION_LEVEL_SERIALIZABLE);
            manager->SetTableMeta(TableId, {
                std::make_shared<TPartitioning>(TVector<TKeyDesc::TPartitionInfo>{partition}, 1),
                {NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)}});
            auto alloc = std::make_shared<TScopedAlloc>(__LOCATION__, TAlignedPagePoolCounters(), false);
            const auto buffer = StartBufferWriter(runtime, edge, manager, alloc);
            THashMap<TActorId, size_t> replies;
            auto observer = CountBufferWriteResults(runtime, buffer, replies);
            auto settings = MakeBufferSinkSettings(runtime, buffer, manager->GetIsolationLevel());
            if (returning) {
                *settings.AddReturningColumns() = settings.GetColumns(0);
            }
            const auto owner = runtime.Register(new TSinkOwner(callbacks, settings));
            SendBufferFrame(runtime, edge, owner, {42}, true);
            auto request = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipe);
            UNIT_ASSERT(request);
            runtime.Send(new IEventHandle(request->Sender, pipe,
                NEvents::TDataEvents::TEvWriteResult::BuildCompleted(ShardId).release(), 0, request->Cookie));
            runtime.WaitFor("write finished", [&] { return callbacks.Finished || !callbacks.Errors.Empty(); });
            UNIT_ASSERT_C(callbacks.Errors.Empty(), callbacks.Errors.ToOneLineString());
            UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1);
            // Under pressure the closing ACK follows the rows and carries IsFinal itself.
            UNIT_ASSERT_VALUES_EQUAL(replies.begin()->second, returning ? 2 : 1);
            if (returning) {
                UNIT_ASSERT_VALUES_EQUAL(callbacks.ReturnedKeys, (TVector<ui64>{42}));
            }
            // Cumulative bytes also catch a projection charged during construction and detached before Send.
            const auto bytes = alloc->Ref().GetOffloadedBytes();
            runtime.Send(buffer, edge, new TEvKqpBuffer::TEvTerminate());
            runtime.Send(owner, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
            return bytes;
        };
        const auto writeBytes = write(false);
        UNIT_ASSERT(writeBytes > 0);
        UNIT_ASSERT_VALUES_EQUAL(write(true), writeBytes);
    }

    Y_UNIT_TEST(ReturningReportsReceiverMemoryLimitAsOverloaded) {
        const auto previous = GetWriteActorSettings();
        Y_DEFER { SetWriteActorSettings(MakeIntrusive<TWriteActorSettings>(previous)); };
        auto limits = MakeIntrusive<TWriteActorSettings>(previous);
        limits->MaxForwardedSize = 1;
        // One two-cell input frame fits. Closing with a second frame flushes both under pressure.
        limits->InFlightMemoryLimitPerActorBytes = 3 * sizeof(TCell);
        SetWriteActorSettings(limits);

        TCallbacks callbacks;
        callbacks.ReturningRowLimit = 0;
        ui64 receiverLimit = 0;
        TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        runtime.SetDispatchTimeout(TDuration::Seconds(5));
        const auto edge = runtime.AllocateEdgeActor();
        const auto pipe = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipe);
        TKeyDesc::TPartitionInfo partition(ShardId);
        partition.Range.ConstructInPlace();
        auto manager = CreateKqpTransactionManager();
        manager->SetIsolationLevel(NKqpProto::ISOLATION_LEVEL_SERIALIZABLE);
        manager->SetTableMeta(TableId, {
            std::make_shared<TPartitioning>(TVector<TKeyDesc::TPartitionInfo>{partition}, 1),
            {NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)}});
        const auto buffer = StartBufferWriter(runtime, edge, manager);
        THashMap<TActorId, size_t> replies;
        auto observer = CountBufferWriteResults(runtime, buffer, replies);
        auto settings = MakeBufferSinkSettings(runtime, buffer, manager->GetIsolationLevel());
        *settings.AddReturningColumns() = settings.GetColumns(0);
        const auto owner = runtime.Register(new TSinkOwner(callbacks, settings));
        SendBufferFrame(runtime, edge, owner, {41}, false);
        runtime.WaitFor("first frame acknowledged", [&] { return callbacks.Resumes > 0; });
        runtime.Send(owner, edge, new TSinkOwner::TEvExecute([&receiverLimit](auto& sink, auto& factory) {
            sink.SendData(MakeData(factory, {42}), 0, Nothing(), true);
            // Admit exactly the first RETURNING batch, independently of the allocator's page size.
            auto& pool = factory.GetPagePool();
            pool.SetLimit(1);
            pool.SetIncreaseMemoryLimitCallback([&pool, &receiverLimit](ui64, ui64 required) {
                if (!receiverLimit) {
                    receiverLimit = required;
                    pool.SetLimit(required);
                }
            });
        }), 0, /*viaActorSystem=*/true);
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        runtime.WaitFor("RETURNING receiver quota error", [&] { return !callbacks.Errors.Empty() || callbacks.Finished; });
        UNIT_ASSERT_C(callbacks.ErrorStatus == NYql::NDqProto::StatusIds::OVERLOADED,
            NYql::NDqProto::StatusIds_StatusCode_Name(callbacks.ErrorStatus));
        UNIT_ASSERT_VALUES_EQUAL(callbacks.Errors.Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(callbacks.Errors.back().GetCode(),
            static_cast<NYql::TIssueCode>(NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED));
        UNIT_ASSERT_STRING_CONTAINS(callbacks.Errors.back().GetMessage(), "Memory limit exceeded");
        UNIT_ASSERT(receiverLimit > 0);
        UNIT_ASSERT_STRING_CONTAINS(callbacks.Errors.back().GetMessage(), TStringBuilder() << receiverLimit << " bytes");
        UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(replies.begin()->second, 2);

        callbacks.ReturningRowLimit = 2;
        const auto resumes = callbacks.Resumes;
        runtime.Send(owner, edge, new TSinkOwner::TEvExecute([](auto& sink, auto& factory) {
            factory.GetPagePool().SetLimit(0);
            factory.GetPagePool().SetIncreaseMemoryLimitCallback({});
            sink.OnOutputConsumerReady();
        }));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        UNIT_ASSERT(callbacks.ReturnedKeys.empty());

        auto request = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipe);
        UNIT_ASSERT(request);
        runtime.Send(new IEventHandle(request->Sender, pipe,
            NEvents::TDataEvents::TEvWriteResult::BuildCompleted(ShardId).release(), 0, request->Cookie));
        runtime.WaitFor("closing ACK delivered after quota error", [&] { return replies.begin()->second == 3; });
        runtime.Send(owner, edge, new TSinkOwner::TEvExecute([](auto& sink, auto&) {
            UNIT_ASSERT_VALUES_EQUAL(sink.GetEgressStats().Chunks, 1);
        }), 0, /*viaActorSystem=*/true);
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        UNIT_ASSERT(!callbacks.Finished);
        UNIT_ASSERT_VALUES_EQUAL(callbacks.Resumes, resumes);
        UNIT_ASSERT_VALUES_EQUAL(callbacks.Errors.Size(), 1);
        runtime.Send(buffer, edge, new TEvKqpBuffer::TEvTerminate());
        runtime.Send(owner, edge, new TEvents::TEvPoison());
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
    }

    Y_UNIT_TEST(ReturningFinishesAfterFinalMessageAndOutputDrain) {
        TCallbacks first, returning;
        returning.ReturningRowLimit = 1;
        TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        runtime.SetDispatchTimeout(TDuration::Seconds(5));
        const auto edge = runtime.AllocateEdgeActor();
        TKeyDesc::TPartitionInfo partition(ShardId);
        partition.Range.ConstructInPlace();
        auto manager = CreateKqpTransactionManager();
        manager->SetIsolationLevel(NKqpProto::ISOLATION_LEVEL_SERIALIZABLE);
        manager->SetTableMeta(TableId, {
            std::make_shared<TPartitioning>(TVector<TKeyDesc::TPartitionInfo>{partition}, 1),
            {NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)}});
        const auto buffer = StartBufferWriter(runtime, edge, manager);
        auto settings = MakeBufferSinkSettings(runtime, buffer, manager->GetIsolationLevel());
        *settings.AddReturningColumns() = settings.GetColumns(0);

        // Priority one can have its closing frame acknowledged before priority zero registers.
        THashMap<TActorId, size_t> replies;
        auto observer = CountBufferWriteResults(runtime, buffer, replies);
        settings.SetPriority(1);
        const auto owner = runtime.Register(new TSinkOwner(returning, settings));
        SendBufferFrame(runtime, edge, owner, {41, 42, 43}, true);
        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        runtime.Send(owner, edge, new TSinkOwner::TEvExecute([](auto& sink, auto&) {
            UNIT_ASSERT_VALUES_EQUAL(sink.GetEgressStats().Chunks, 1);
        }));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        UNIT_ASSERT(!returning.Finished && returning.ReturnedKeys.empty());
        UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1);
        const auto forward = replies.begin()->first;
        UNIT_ASSERT_VALUES_EQUAL(replies.at(forward), 1);

        settings.SetPriority(0);
        const auto firstOwner = runtime.Register(new TSinkOwner(first, settings));
        SendBufferFrame(runtime, edge, firstOwner, {}, true);
        runtime.WaitFor("empty RETURNING finished and next producer delivered its first row", [&] {
            return first.Finished && !returning.ReturnedKeys.empty();
        });
        UNIT_ASSERT(first.ReturnedKeys.empty());
        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT(!returning.Finished);
        UNIT_ASSERT_VALUES_EQUAL(returning.ReturnedKeys, (TVector<ui64>{41}));

        for (size_t limit : {2, 3}) {
            returning.ReturningRowLimit = limit;
            runtime.Send(owner, edge, new TSinkOwner::TEvExecute([](auto& sink, auto&) {
                sink.OnOutputConsumerReady();
                UNIT_ASSERT_VALUES_EQUAL(sink.GetEgressStats().Chunks, 1);
            }));
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
            UNIT_ASSERT_VALUES_EQUAL(returning.ReturnedKeys.size(), limit);
            UNIT_ASSERT_VALUES_EQUAL(returning.Finished, limit == 3);
        }
        UNIT_ASSERT_VALUES_EQUAL(returning.ReturnedKeys, (TVector<ui64>{41, 42, 43}));
        // After the early closing ACK, one message carries both the rows and IsFinal.
        UNIT_ASSERT_VALUES_EQUAL(replies.at(forward), 2);
        UNIT_ASSERT_C(returning.Errors.Empty(), returning.Errors.ToOneLineString());
        runtime.Send(buffer, edge, new TEvKqpBuffer::TEvTerminate());
        for (const auto id : {firstOwner, owner}) {
            runtime.Send(id, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        }
    }

    Y_UNIT_TEST(ReturningRowsArriveBeforeShardAck) {
        const auto previous = GetWriteActorSettings();
        Y_DEFER { SetWriteActorSettings(MakeIntrusive<TWriteActorSettings>(previous)); };
        auto limits = MakeIntrusive<TWriteActorSettings>(previous);
        limits->MaxForwardedSize = 1;
        // Each input row and the RETURNING projection contain two inline cells.
        limits->InFlightMemoryLimitPerActorBytes = 3 * sizeof(TCell);
        SetWriteActorSettings(limits);

        TCallbacks returning, other;
        TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        runtime.SetDispatchTimeout(TDuration::Seconds(5));
        const auto edge = runtime.AllocateEdgeActor();
        const auto pipe = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipe);
        auto manager = CreateKqpTransactionManager();
        manager->SetIsolationLevel(NKqpProto::ISOLATION_LEVEL_SERIALIZABLE);
        const TTableId otherTable(TableId.PathId.OwnerId, TableId.PathId.LocalPathId + 1, TableId.SchemaVersion);
        for (const auto& [table, shard] : {std::pair{TableId, ShardId}, std::pair{otherTable, OtherShardId}}) {
            TKeyDesc::TPartitionInfo partition(shard);
            partition.Range.ConstructInPlace();
            manager->SetTableMeta(table, {
                std::make_shared<TPartitioning>(TVector<TKeyDesc::TPartitionInfo>{partition}, 1),
                {NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)}});
        }

        const auto buffer = StartBufferWriter(runtime, edge, manager);
        auto settings = MakeBufferSinkSettings(runtime, buffer, manager->GetIsolationLevel());
        *settings.AddReturningColumns() = settings.GetColumns(0);
        *settings.AddReturningColumns() = settings.GetColumns(1);
        const auto producerA = runtime.Register(new TSinkOwner(returning, settings));
        SendBufferFrame(runtime, edge, producerA, {42}, false);
        runtime.WaitFor("early ACK for producer A", [&] { return returning.Resumes > 0; });
        UNIT_ASSERT(returning.ReturnedKeys.empty());

        settings.SetPriority(1);
        settings.MutableTable()->SetTableId(otherTable.PathId.LocalPathId);
        settings.MutableTable()->SetPath("/Root/Other");
        const auto producerB = runtime.Register(new TSinkOwner(other, settings));
        SendBufferFrame(runtime, edge, producerB, {43}, false);
        auto writeA = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipe);
        auto writeB = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipe);
        UNIT_ASSERT(writeA && writeB);
        if (writeA->Get()->TabletId != ShardId) {
            std::swap(writeA, writeB);
        }
        UNIT_ASSERT_VALUES_EQUAL(writeA->Get()->TabletId, ShardId);
        UNIT_ASSERT_VALUES_EQUAL(writeB->Get()->TabletId, OtherShardId);
        auto acknowledge = [&](const auto& write) {
            runtime.Send(new IEventHandle(write->Sender, pipe,
                NEvents::TDataEvents::TEvWriteResult::BuildCompleted(write->Get()->TabletId).release(), 0, write->Cookie));
        };
        runtime.WaitFor("both open producers receive their rows", [&] {
            return !returning.ReturnedKeys.empty() && !other.ReturnedKeys.empty();
        });
        UNIT_ASSERT_VALUES_EQUAL(returning.ReturnedKeys, (TVector<ui64>{42}));
        UNIT_ASSERT_VALUES_EQUAL(other.ReturnedKeys, (TVector<ui64>{43}));
        // A's input was acknowledged before the flush. B has received only rows.
        runtime.Send(producerB, edge, new TSinkOwner::TEvExecute([](auto& sink, auto&) {
            UNIT_ASSERT(sink.GetFreeSpace() < 0);
            UNIT_ASSERT_VALUES_EQUAL(sink.GetEgressStats().Chunks, 0);
        }));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        UNIT_ASSERT(!returning.Finished && !other.Finished);

        const auto resumes = other.Resumes;
        acknowledge(writeA);
        runtime.WaitFor("producer B can continue writing once one shard drains", [&] { return other.Resumes > resumes; });
        SendBufferFrame(runtime, edge, producerA, {}, true);
        runtime.WaitFor("producer A finished", [&] { return returning.Finished; });
        acknowledge(writeB);
        SendBufferFrame(runtime, edge, producerB, {}, true);
        runtime.WaitFor("producer B finished", [&] { return other.Finished; });
        UNIT_ASSERT_C(returning.Errors.Empty(), returning.Errors.ToOneLineString());
        UNIT_ASSERT_C(other.Errors.Empty(), other.Errors.ToOneLineString());
        runtime.Send(buffer, edge, new TEvKqpBuffer::TEvTerminate());
        for (const auto owner : {producerA, producerB}) {
            runtime.Send(owner, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        }
    }

    Y_UNIT_TEST(NonzeroPriorityFlushesOpenFrameUnderPressure) {
        CheckProducerCanContinueWriting(EOpenFrame::NonzeroPriority);
    }

    Y_UNIT_TEST(PathOwnerCanContinueWritingWithBlockedInput) {
        CheckProducerCanContinueWriting(EOpenFrame::BlockedInput);
    }

    enum class EWriteResolveOrder { CommitAfterAck, CommitBeforeAck, FlushBeforeResolve, FlushDuringResolve };

    void CheckWriteResolveBeforeCommit(EWriteResolveOrder order, bool retryTimer, bool transferLocks) {
        const bool readCommitted = order == EWriteResolveOrder::FlushBeforeResolve
            || order == EWriteResolveOrder::FlushDuringResolve;
        const auto previous = GetWriteActorSettings();
        Y_DEFER { SetWriteActorSettings(MakeIntrusive<TWriteActorSettings>(previous)); };
        auto limits = MakeIntrusive<TWriteActorSettings>(previous);
        limits->MaxWriteAttempts = 1;
        limits->MaxRetryResolvesPerShard = 1;
        // One row has two inline cells. Exactly filling the buffer sends the ordinary write
        // under pressure and allows the sink to finish before its shard ACK.
        limits->InFlightMemoryLimitPerActorBytes = order == EWriteResolveOrder::FlushBeforeResolve
            ? 64_MB : 2 * sizeof(TCell);
        limits->StartRetryDelay = TDuration::Seconds(1);
        limits->MaxRetryDelay = TDuration::Seconds(1);
        limits->UnsertaintyRatio = 0;
        SetWriteActorSettings(limits);

        TCallbacks callbacks;
        TTestActorRuntime runtime;
        TAppPrepare app;
        app.FeatureFlags.SetEnableDataShardUncommittedWriteSeqNum(true);
        app.FeatureFlags.SetEnableDataShardLocksTransferOnSplit(transferLocks);
        runtime.Initialize(app.Unwrap());
        runtime.SetDispatchTimeout(TDuration::Seconds(5));
        const auto edge = runtime.AllocateEdgeActor();
        const auto scheme = runtime.AllocateEdgeActor();
        const auto pipe = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeSchemeCacheID(), scheme);
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipe);
        TKeyDesc::TPartitionInfo partition(ShardId);
        partition.Range.ConstructInPlace();
        auto topology = std::make_shared<TPartitioning>(TVector<TKeyDesc::TPartitionInfo>{partition}, 1);
        auto manager = CreateKqpTransactionManager();
        manager->SetIsolationLevel(readCommitted ? NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW
                                                 : NKqpProto::ISOLATION_LEVEL_SERIALIZABLE);
        manager->SetHasSnapshot(true);
        manager->SetTableMeta(TableId, {topology, {NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)}});
        const auto buffer = StartBufferWriter(runtime, edge, manager);
        auto settings = MakeBufferSinkSettings(runtime, buffer, manager->GetIsolationLevel());
        if (!readCommitted) {
            *settings.AddReturningColumns() = settings.GetColumns(0);
        }
        const auto owner = runtime.Register(new TSinkOwner(callbacks, settings));
        runtime.Send(owner, edge, new TSinkOwner::TEvExecute([](auto& sink, auto& factory) {
            sink.SendData(MakeData(factory, {1}), 0, Nothing(), true);
        }), 0, /*viaActorSystem=*/true);
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        runtime.WaitFor("sink finished before flush or commit", [&] {
            return callbacks.Finished || !callbacks.Errors.Empty();
        });
        UNIT_ASSERT_C(callbacks.Errors.Empty(), callbacks.Errors.ToOneLineString());
        auto flushStatement = [&] {
            auto flush = MakeHolder<TEvKqpBuffer::TEvFlush>();
            flush->ExecuterActorId = edge;
            runtime.Send(buffer, edge, flush.Release());
        };
        auto commit = [&] {
            auto event = MakeHolder<TEvKqpBuffer::TEvCommit>();
            event->ExecuterActorId = edge;
            event->TxId = 99;
            runtime.Send(buffer, edge, event.Release());
        };
        if (order == EWriteResolveOrder::FlushBeforeResolve) {
            flushStatement();
        }

        using TWrite = NEvents::TDataEvents::TEvWrite;
        using TResult = NEvents::TDataEvents::TEvWriteResult;
        using TResolve = TEvTxProxySchemeCache::TEvResolveKeySet;
        auto write = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipe);
        UNIT_ASSERT(write);
        const auto& record = static_cast<const TWrite&>(*write->Get()->Ev).Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetLockMode(),
            readCommitted ? NKikimrDataEvents::PESSIMISTIC_NONE : NKikimrDataEvents::OPTIMISTIC);
        UNIT_ASSERT_VALUES_EQUAL(record.OperationsSize(), 1);
        const auto& operation = record.GetOperations(0);
        UNIT_ASSERT(operation.HasWriteSeqNum());
        runtime.EnableScheduleForActor(write->Sender);
        runtime.Send(write->Sender, pipe, new TEvPipeCache::TEvDeliveryProblem(ShardId, false));
        auto resolve = runtime.GrabEdgeEvent<TResolve>(scheme);
        UNIT_ASSERT(resolve);
        auto replyToResolve = [&](bool success) {
            auto request = std::move(resolve->Get()->Request);
            if (success) {
                auto& entry = request->ResultSet.at(0);
                entry.Status = NSchemeCache::TSchemeCacheRequest::EStatus::OkData;
                entry.KeyDescription->Partitioning = topology;
            } else {
                request->ErrorCount = 1;
            }
            runtime.Send(resolve->Sender, scheme, new TEvTxProxySchemeCache::TEvResolveKeySetResult(request));
        };
        if (retryTimer) {
            replyToResolve(false);
        }
        if (order == EWriteResolveOrder::CommitBeforeAck || order == EWriteResolveOrder::FlushDuringResolve) {
            if (readCommitted) {
                flushStatement();
            } else {
                commit();
            }
            // A forced flush and another delivery notification must leave the original cookie valid.
            runtime.Send(write->Sender, pipe, new TEvPipeCache::TEvDeliveryProblem(ShardId, false));
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
            for (const auto& event : runtime.CaptureMailboxEvents(pipe.Hint(), pipe.NodeId())) {
                UNIT_ASSERT(event->GetTypeRewrite() != TEvPipeCache::EvForward);
            }
        }

        NKikimrDataEvents::TLock lock;
        lock.SetLockId(17);
        lock.SetDataShard(ShardId);
        lock.SetCreatedOn(ShardId);
        lock.SetSchemeShard(TableId.PathId.OwnerId);
        lock.SetPathId(TableId.PathId.LocalPathId);
        lock.SetHasWrites(true);
        *lock.AddWriteSeqNums() = operation.GetWriteSeqNum();
        // Delivery was uncertain: the original write can still ACK while resolving.
        runtime.Send(new IEventHandle(write->Sender, pipe,
            TResult::BuildCompleted(ShardId, 0, lock).release(), 0, write->Cookie));
        runtime.WaitFor("ordinary write lock collected", [&] { return manager->GetLocks(ShardId).size() == 1; });

        if (order == EWriteResolveOrder::CommitAfterAck) {
            commit();
        }
        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT(manager->GetState(ShardId) == IKqpTransactionManager::PROCESSING);
        for (const auto& event : runtime.CaptureMailboxEvents(edge.Hint(), edge.NodeId())) {
            UNIT_ASSERT(event->GetTypeRewrite() != TEvKqpBuffer::TEvResult::EventType);
            UNIT_ASSERT(event->GetTypeRewrite() != TEvKqpBuffer::TEvError::EventType);
        }
        if (retryTimer) {
            // Neither the last ACK nor the flush/commit may bypass the retry delay.
            UNIT_ASSERT(runtime.CaptureMailboxEvents(scheme.Hint(), scheme.NodeId()).empty());
            resolve = runtime.GrabEdgeEvent<TResolve>(scheme, TDuration::Seconds(2));
            UNIT_ASSERT(resolve);
        }
        replyToResolve(true);
        if (readCommitted) {
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvKqpBuffer::TEvResult>(edge));
            commit();
        }
        if (readCommitted && transferLocks) {
            resolve = runtime.GrabEdgeEvent<TResolve>(scheme);
            UNIT_ASSERT(resolve);
            replyToResolve(true);
        }
        auto commitWrite = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipe);
        UNIT_ASSERT(commitWrite);
        const auto& locks = static_cast<const TWrite&>(*commitWrite->Get()->Ev).Record.GetLocks();
        UNIT_ASSERT(locks.GetOp() == NKikimrDataEvents::TKqpLocks::Commit);
        UNIT_ASSERT_VALUES_EQUAL(locks.LocksSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(locks.GetLocks(0).GetLockId(), lock.GetLockId());
        runtime.Send(new IEventHandle(commitWrite->Sender, pipe,
            TResult::BuildCompleted(ShardId, 99).release(), 0, commitWrite->Cookie));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvKqpBuffer::TEvResult>(edge));
        UNIT_ASSERT(manager->IsTxFinished());
        runtime.Send(owner, edge, new TEvents::TEvPoison());
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
    }

    Y_UNIT_TEST_TWIN(CommitWaitsForWriteResolve, RetryTimer) {
        CheckWriteResolveBeforeCommit(EWriteResolveOrder::CommitAfterAck, RetryTimer, /*transferLocks=*/false);
    }

    Y_UNIT_TEST_TWIN(CommitDuringWriteResolveKeepsOriginalAck, RetryTimer) {
        CheckWriteResolveBeforeCommit(EWriteResolveOrder::CommitBeforeAck, RetryTimer, /*transferLocks=*/false);
    }

    Y_UNIT_TEST_TWIN(ReadCommittedFlushWaitsForWriteResolve, RetryTimer) {
        CheckWriteResolveBeforeCommit(EWriteResolveOrder::FlushBeforeResolve, RetryTimer, /*transferLocks=*/true);
    }

    Y_UNIT_TEST_TWIN(ReadCommittedFlushDuringWriteResolveWithoutLockTransfer, RetryTimer) {
        CheckWriteResolveBeforeCommit(EWriteResolveOrder::FlushDuringResolve, RetryTimer, /*transferLocks=*/false);
    }

    enum class EResolveOutcome {
        Rollback,
        LateBootstrap,
        RejectedLock,
        StalePartitioning,
        SerializableRead,
        TransferDisabled,
        MissingTableMetadata,
    };

    void CheckPendingRollback(TTestActorRuntime& runtime, TActorId writer, TActorId edge, TActorId pipeCache,
            const IKqpTransactionManagerPtr& manager, const std::function<void()>& deliverLateEvent) {
        auto rollback = MakeHolder<TEvKqpBuffer::TEvRollback>();
        rollback->ExecuterActorId = edge;
        runtime.Send(writer, edge, rollback.Release());
        auto rollbackWrite = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
        UNIT_ASSERT(rollbackWrite);
        UNIT_ASSERT_VALUES_EQUAL(rollbackWrite->Sender, writer);
        const auto& rollbackRecord = static_cast<const NEvents::TDataEvents::TEvWrite&>(*rollbackWrite->Get()->Ev).Record;
        UNIT_ASSERT(rollbackRecord.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Rollback);
        UNIT_ASSERT(manager->IsRollBack());

        deliverLateEvent();
        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT(manager->IsRollBack());
        UNIT_ASSERT_VALUES_EQUAL(manager->GetShardsCount(), 1);
        UNIT_ASSERT(manager->HasShard(ShardId));
        UNIT_ASSERT_VALUES_EQUAL(manager->GetLocks(ShardId).size(), 1);
        for (const auto& event : runtime.CaptureMailboxEvents(pipeCache.Hint(), pipeCache.NodeId())) {
            UNIT_ASSERT(event->GetTypeRewrite() != TEvPipeCache::EvForward);
        }
        runtime.Send(new IEventHandle(writer, pipeCache,
            NEvents::TDataEvents::TEvWriteResult::BuildCompleted(ShardId).release(), 0, rollbackWrite->Cookie));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvKqpBuffer::TEvResult>(edge));
    }

    TPartitioning::TCPtr MakeSplitPartitioning() {
        TKeyDesc::TPartitionInfo left(ReplacementShardId);
        left.Range.ConstructInPlace();
        left.Range->EndKeyPrefix = TSerializedCellVec(TVector<TCell>{TCell::Make(ui64(100))});
        TKeyDesc::TPartitionInfo right(OtherShardId);
        right.Range.ConstructInPlace();
        return std::make_shared<TPartitioning>(
            TVector<TKeyDesc::TPartitionInfo>{left, right}, 2);
    }

    void CheckWriterResolveOutcome(EResolveOutcome outcome, bool split) {
        TTestActorRuntime runtime;
        TAppPrepare app;
        app.FeatureFlags.SetEnableDataShardUncommittedWriteSeqNum(true);
        app.FeatureFlags.SetEnableDataShardLocksTransferOnSplit(outcome != EResolveOutcome::TransferDisabled);
        runtime.Initialize(app.Unwrap());
        runtime.SetDispatchTimeout(TDuration::Seconds(5));
        const auto edge = runtime.AllocateEdgeActor();
        const auto schemeCache = runtime.AllocateEdgeActor();
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeSchemeCacheID(), schemeCache);
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipeCache);

        TKeyDesc::TPartitionInfo partition(ShardId);
        partition.Range.ConstructInPlace();
        auto partitioning = std::make_shared<TPartitioning>(
            TVector<TKeyDesc::TPartitionInfo>{partition}, 1);
        auto manager = CreateKqpTransactionManager();
        manager->SetIsolationLevel(outcome == EResolveOutcome::SerializableRead
            ? NKqpProto::ISOLATION_LEVEL_SERIALIZABLE : NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW);
        manager->SetHasSnapshot(true);
        if (outcome != EResolveOutcome::MissingTableMetadata) {
            manager->SetTableMeta(TableId, {partitioning, {NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)}});
        }
        if (outcome == EResolveOutcome::SerializableRead) {
            // Plain reads register locks without split/merge range metadata.
            manager->AddShard(ShardId, false, "/Root/Table", TableId.PathId);
            manager->AddAction(ShardId, IKqpTransactionManager::EAction::READ);
            NKikimrDataEvents::TLock readLock;
            readLock.SetLockId(17);
            readLock.SetDataShard(ShardId);
            readLock.SetSchemeShard(TableId.PathId.OwnerId);
            readLock.SetPathId(TableId.PathId.LocalPathId);
            UNIT_ASSERT(manager->AddLock(ShardId, readLock));
        }

        const auto writer = StartBufferWriter(runtime, edge, manager);
        auto settings = MakeBufferSinkSettings(runtime, writer, manager->GetIsolationLevel());
        TCallbacks callbacks;
        const auto owner = runtime.Register(new TSinkOwner(callbacks, settings));
        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        runtime.Send(owner, edge, new TSinkOwner::TEvExecute([](auto& sink, auto& factory) {
            sink.SendData(MakeData(factory, {1}), 0, Nothing(), true);
        }));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        if (outcome == EResolveOutcome::MissingTableMetadata) {
            // Auxiliary writers resolve themselves without a table entry from
            // the executer, as happens for a fulltext relevance dictionary.
            auto initialResolve = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(schemeCache);
            UNIT_ASSERT(initialResolve);
            auto request = std::move(initialResolve->Get()->Request);
            UNIT_ASSERT_VALUES_EQUAL(request->ResultSet.size(), 1);
            request->ResultSet.front().Status = NSchemeCache::TSchemeCacheRequest::EStatus::OkData;
            request->ResultSet.front().KeyDescription->Partitioning = partitioning;
            runtime.Send(initialResolve->Sender, schemeCache,
                new TEvTxProxySchemeCache::TEvResolveKeySetResult(request));
        }
        runtime.WaitFor("forward sink finished", [&] { return callbacks.Finished || !callbacks.Errors.Empty(); });
        UNIT_ASSERT_C(callbacks.Errors.Empty(), callbacks.Errors.ToOneLineString());

        auto flush = MakeHolder<TEvKqpBuffer::TEvFlush>();
        flush->ExecuterActorId = edge;
        runtime.Send(writer, edge, flush.Release());
        auto dataWrite = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
        UNIT_ASSERT(dataWrite);
        UNIT_ASSERT_VALUES_EQUAL(dataWrite->Get()->TabletId, ShardId);
        const auto& record = static_cast<const NEvents::TDataEvents::TEvWrite&>(*dataWrite->Get()->Ev).Record;
        UNIT_ASSERT_VALUES_EQUAL(record.OperationsSize(), 1);
        if (outcome == EResolveOutcome::SerializableRead) {
            UNIT_ASSERT_C(callbacks.Errors.Empty(), callbacks.Errors.ToOneLineString());
            UNIT_ASSERT(!manager->BrokenLocks());
            if (split) {
                // The WSN write is still unacknowledged when its pipe breaks.
                UNIT_ASSERT(record.GetOperations(0).HasWriteSeqNum());
                runtime.Send(dataWrite->Sender, pipeCache, new TEvPipeCache::TEvDeliveryProblem(ShardId, false));
                auto resolve = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(schemeCache);
                UNIT_ASSERT(resolve);
                auto request = std::move(resolve->Get()->Request);
                auto& entry = request->ResultSet.at(0);
                entry.Status = NSchemeCache::TSchemeCacheRequest::EStatus::OkData;
                entry.KeyDescription->Partitioning = MakeSplitPartitioning();
                runtime.Send(resolve->Sender, schemeCache, new TEvTxProxySchemeCache::TEvResolveKeySetResult(request));

                auto error = runtime.GrabEdgeEvent<TEvKqpBuffer::TEvError>(edge);
                UNIT_ASSERT(error);
                UNIT_ASSERT(error->Get()->StatusCode == NYql::NDqProto::StatusIds::UNAVAILABLE);
                UNIT_ASSERT_VALUES_EQUAL(manager->GetLocks(ShardId).size(), 1);
                UNIT_ASSERT(!manager->HasShard(ReplacementShardId));
                UNIT_ASSERT(!manager->HasShard(OtherShardId));
                for (const auto& event : runtime.CaptureMailboxEvents(pipeCache.Hint(), pipeCache.NodeId())) {
                    UNIT_ASSERT(event->GetTypeRewrite() != TEvPipeCache::EvForward);
                }
            }
            runtime.Send(writer, edge, new TEvKqpBuffer::TEvTerminate());
            runtime.Send(owner, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
            return;
        }
        NKikimrDataEvents::TLock lock;
        lock.SetLockId(17);
        lock.SetDataShard(ShardId);
        lock.SetCreatedOn(ShardId);
        lock.SetSchemeShard(TableId.PathId.OwnerId);
        lock.SetPathId(TableId.PathId.LocalPathId);
        lock.SetGeneration(3);
        lock.SetCounter(4);
        lock.SetHasWrites(true);
        *lock.AddWriteSeqNums() = record.GetOperations(0).GetWriteSeqNum();
        runtime.Send(new IEventHandle(dataWrite->Sender, pipeCache,
            NEvents::TDataEvents::TEvWriteResult::BuildCompleted(ShardId, 0, lock).release(),
            0, dataWrite->Cookie));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvKqpBuffer::TEvResult>(edge));
        UNIT_ASSERT_VALUES_EQUAL(manager->GetLocks(ShardId).size(), 1);
        if (outcome == EResolveOutcome::LateBootstrap) {
            // Table A already owns a lock. Delay the buffer's child for table B
            // until the rollback request to A is in flight.
            const TTableId otherTable(1, 3, 3);
            TKeyDesc::TPartitionInfo otherPartition(OtherShardId);
            otherPartition.Range.ConstructInPlace();
            manager->SetTableMeta(otherTable, {std::make_shared<TPartitioning>(
                TVector<TKeyDesc::TPartitionInfo>{otherPartition}, 1), {NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)}});
            settings.MutableTable()->SetTableId(otherTable.PathId.LocalPathId);
            settings.MutableTable()->SetPath("/Root/OtherTable");
            TCallbacks otherCallbacks;
            TBlockEvents<TEvents::TEvBootstrap> bootstrap(runtime, [&](const auto& ev) {
                return ev->Sender == writer;
            });
            const auto otherOwner = runtime.Register(new TSinkOwner(otherCallbacks, std::move(settings)));
            runtime.Send(otherOwner, edge, new TSinkOwner::TEvExecute([](auto& sink, auto& factory) {
                sink.SendData(MakeData(factory, {1}), 0, Nothing(), true);
            }), 0, /* viaActorSystem */ true);
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
            runtime.WaitFor("table writer bootstrap", [&] { return !bootstrap.empty(); });
            UNIT_ASSERT_VALUES_EQUAL(bootstrap.size(), 1);
            CheckPendingRollback(runtime, writer, edge, pipeCache, manager, [&] { bootstrap.Stop().Unblock(); });
            UNIT_ASSERT_C(otherCallbacks.Errors.Empty(), otherCallbacks.Errors.ToOneLineString());
            for (const auto& id : {owner, otherOwner}) {
                runtime.Send(id, edge, new TEvents::TEvPoison());
                UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
            }
            return;
        }
        if (outcome == EResolveOutcome::RejectedLock) {
            // Each copy is valid on its own. The resolve must reject their
            // inconsistent generations before the writer proceeds to prepare.
            const ui64 otherCopy = OtherShardId + 1;
            manager->AddShard(otherCopy, false, "/Root/Table", TableId.PathId);
            manager->AddAction(otherCopy, IKqpTransactionManager::EAction::WRITE);
            auto conflictingCopy = lock;
            conflictingCopy.SetGeneration(lock.GetGeneration() + 1);
            UNIT_ASSERT(manager->AddLock(otherCopy, conflictingCopy));
            UNIT_ASSERT(!manager->BrokenLocks());
        }

        auto commit = MakeHolder<TEvKqpBuffer::TEvCommit>();
        commit->ExecuterActorId = edge;
        commit->TxId = 99;
        runtime.Send(writer, edge, commit.Release());
        if (outcome == EResolveOutcome::TransferDisabled) {
            auto commitWrite = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
            UNIT_ASSERT(commitWrite);
            const auto& committed = static_cast<const NEvents::TDataEvents::TEvWrite&>(*commitWrite->Get()->Ev).Record;
            UNIT_ASSERT_VALUES_EQUAL(committed.GetLocks().LocksSize(), 1);
            const auto& expected = committed.GetLocks().GetLocks(0);
            UNIT_ASSERT_VALUES_EQUAL(expected.GetCreatedOn(), ShardId);
            UNIT_ASSERT_VALUES_EQUAL(expected.GetWriteSeqNums(0).GetWriteSeqNum(), lock.GetWriteSeqNums(0).GetWriteSeqNum());
            runtime.Send(new IEventHandle(commitWrite->Sender, pipeCache,
                NEvents::TDataEvents::TEvWriteResult::BuildCompleted(ShardId, 99).release(), 0, commitWrite->Cookie));
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvKqpBuffer::TEvResult>(edge));
            UNIT_ASSERT(manager->IsTxFinished());
            runtime.Send(owner, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
            return;
        }
        auto resolve = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(schemeCache);
        UNIT_ASSERT(resolve);
        // Hold the child writer's SchemeCache reply until the test releases it.
        UNIT_ASSERT(resolve->Sender != writer);
        if (outcome == EResolveOutcome::StalePartitioning) {
            // An independent lock actor registers a successor while the writer's
            // pre-prepare request for the old topology is in flight.
            const auto current = MakeSplitPartitioning();
            manager->AddShard(ReplacementShardId, false, "/Root/Table", TableId.PathId,
                MakeShardMeta(TableId.PathId, current, ReplacementShardId, 1));
            manager->AddAction(ReplacementShardId, IKqpTransactionManager::EAction::PESSIMISTIC_LOCK);
            UNIT_ASSERT(manager->AddLock(ReplacementShardId, lock));
            auto reply = [&](const TPartitioning::TCPtr& topology) {
                auto request = std::move(resolve->Get()->Request);
                auto& entry = request->ResultSet.at(0);
                entry.Status = NSchemeCache::TSchemeCacheRequest::EStatus::OkData;
                entry.KeyDescription->Partitioning = topology;
                runtime.Send(resolve->Sender, schemeCache, new TEvTxProxySchemeCache::TEvResolveKeySetResult(request));
            };
            // A repeated stale result must neither complete the round nor
            // invalidate a participant. Only an accepted result resets the budget.
            const ui64 retries = split ? 1 : GetWriteActorSettings().MaxResolveAttempts;
            for (ui64 i = 0; i < retries; ++i) {
                reply(partitioning);
                resolve = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(schemeCache);
                UNIT_ASSERT(resolve);
                UNIT_ASSERT(!manager->BrokenLocks());
                UNIT_ASSERT(manager->HasShard(ShardId));
                UNIT_ASSERT_VALUES_EQUAL(manager->GetLocks(ReplacementShardId).size(), 1);
                for (const auto& event : runtime.CaptureMailboxEvents(pipeCache.Hint(), pipeCache.NodeId())) {
                    UNIT_ASSERT(event->GetTypeRewrite() != TEvPipeCache::EvForward);
                }
            }
            if (split) {
                reply(current);
                THashSet<ui64> prepared;
                for (size_t i = 0; i < 2; ++i) {
                    auto write = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
                    UNIT_ASSERT(write);
                    const auto& msg = static_cast<const NEvents::TDataEvents::TEvWrite&>(*write->Get()->Ev).Record;
                    UNIT_ASSERT(msg.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Commit);
                    UNIT_ASSERT_VALUES_EQUAL(msg.GetLocks().LocksSize(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(msg.GetLocks().GetLocks(0).GetCreatedOn(), ShardId);
                    prepared.insert(write->Get()->TabletId);
                }
                UNIT_ASSERT(prepared.contains(ReplacementShardId) && prepared.contains(OtherShardId));
                UNIT_ASSERT(!manager->HasShard(ShardId));
            } else {
                reply(partitioning);
                auto error = runtime.GrabEdgeEvent<TEvKqpBuffer::TEvError>(edge);
                UNIT_ASSERT(error);
                UNIT_ASSERT(error->Get()->StatusCode == NYql::NDqProto::StatusIds::UNAVAILABLE);
                UNIT_ASSERT(!manager->BrokenLocks());
            }
            runtime.Send(writer, edge, new TEvKqpBuffer::TEvTerminate());
            runtime.Send(owner, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
            return;
        }
        auto request = std::move(resolve->Get()->Request);
        UNIT_ASSERT_VALUES_EQUAL(request->ResultSet.size(), 1);
        auto& entry = request->ResultSet.front();
        entry.Status = NSchemeCache::TSchemeCacheRequest::EStatus::OkData;
        entry.KeyDescription->Partitioning = split ? MakeSplitPartitioning() : partitioning;

        if (outcome == EResolveOutcome::MissingTableMetadata) {
            runtime.Send(resolve->Sender, schemeCache, new TEvTxProxySchemeCache::TEvResolveKeySetResult(request));
            auto write = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
            UNIT_ASSERT(write);
            const auto& record = static_cast<const NEvents::TDataEvents::TEvWrite&>(*write->Get()->Ev).Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetLocks().LocksSize(), 1);
            UNIT_ASSERT_EQUAL(record.GetLocks().GetOp(), NKikimrDataEvents::TKqpLocks::Commit);
            runtime.Send(new IEventHandle(write->Sender, pipeCache,
                NEvents::TDataEvents::TEvWriteResult::BuildCompleted(ShardId, 99).release(), 0, write->Cookie));
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvKqpBuffer::TEvResult>(edge));
            UNIT_ASSERT(manager->IsTxFinished());
            runtime.Send(owner, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
            return;
        }
        if (outcome == EResolveOutcome::RejectedLock) {
            runtime.Send(resolve->Sender, schemeCache, new TEvTxProxySchemeCache::TEvResolveKeySetResult(request));
            auto error = runtime.GrabEdgeEvent<TEvKqpBuffer::TEvError>(edge);
            UNIT_ASSERT(error);
            UNIT_ASSERT(error->Get()->StatusCode == NYql::NDqProto::StatusIds::ABORTED);
            UNIT_ASSERT(manager->BrokenLocks());
            // OnError synchronously terminates the child writer. The resolve
            // handler must stop before accessing the cleared controller.
            for (const auto& event : runtime.CaptureMailboxEvents(pipeCache.Hint(), pipeCache.NodeId())) {
                UNIT_ASSERT(event->GetTypeRewrite() != TEvPipeCache::EvForward);
            }
            runtime.Send(writer, edge, new TEvKqpBuffer::TEvTerminate());
            runtime.Send(owner, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
            return;
        }

        CheckPendingRollback(runtime, writer, edge, pipeCache, manager, [&] {
            runtime.Send(resolve->Sender, schemeCache, new TEvTxProxySchemeCache::TEvResolveKeySetResult(request));
        });
        UNIT_ASSERT_C(callbacks.Errors.Empty(), callbacks.Errors.ToOneLineString());

        runtime.Send(owner, edge, new TEvents::TEvPoison());
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
    }

    Y_UNIT_TEST(LateWriterBootstrapAfterRollback) {
        CheckWriterResolveOutcome(EResolveOutcome::LateBootstrap, false);
    }

    Y_UNIT_TEST(LateWriterResolveAfterRollback) {
        for (const bool split : {false, true}) {
            CheckWriterResolveOutcome(EResolveOutcome::Rollback, split);
        }
    }

    Y_UNIT_TEST(StalePartitioningRetriesBeforePrepare) {
        CheckWriterResolveOutcome(EResolveOutcome::StalePartitioning, true);
    }

    Y_UNIT_TEST(StalePartitioningRetryLimitReturnsUnavailable) {
        CheckWriterResolveOutcome(EResolveOutcome::StalePartitioning, false);
    }

    Y_UNIT_TEST(RejectedWriterResolveStopsProcessing) {
        for (const bool split : {false, true}) {
            CheckWriterResolveOutcome(EResolveOutcome::RejectedLock, split);
        }
    }

    Y_UNIT_TEST(SerializableReadBeforeFirstWrite) {
        CheckWriterResolveOutcome(EResolveOutcome::SerializableRead, false);
    }

    Y_UNIT_TEST(SerializableWriteRejectsSplitBeforeReroute) {
        const auto previous = GetWriteActorSettings();
        Y_DEFER { SetWriteActorSettings(MakeIntrusive<TWriteActorSettings>(previous)); };
        auto settings = MakeIntrusive<TWriteActorSettings>(previous);
        settings->MaxWriteAttempts = 1;
        SetWriteActorSettings(settings);
        CheckWriterResolveOutcome(EResolveOutcome::SerializableRead, true);
    }

    // Two such values fit in one 16 MiB message. The 8 MiB operation target puts each in its own matrix.
    constexpr size_t LargeWriteValueBytes = 8_MB - 24;

    struct TBufferedWriteFixture {
        const TWriteActorSettings Previous = GetWriteActorSettings();
        TCallbacks Callbacks;
        TTestActorRuntime Runtime;
        TActorId Edge, Pipe, Writer, Owner;
        IKqpTransactionManagerPtr Manager = CreateKqpTransactionManager();

        TBufferedWriteFixture(ui64 payloadLimit, ui64 memoryLimit, TPartitioning::TCPtr partitioning = {},
                bool streamWrite = true, bool enablePayloadLimit = true) {
            // Inject actor settings directly so protocol tests can exercise several messages with less memory.
            auto limits = MakeIntrusive<TWriteActorSettings>(Previous);
            limits->EnableDataShardWritePayloadLimit = enablePayloadLimit;
            limits->DataShardMaxWritePayloadBytes = payloadLimit;
            limits->InFlightMemoryLimitPerActorBytes = memoryLimit;
            SetWriteActorSettings(limits);
            TAppPrepare app;
            app.FeatureFlags.SetEnableDataShardUncommittedWriteSeqNum(false);
            Runtime.Initialize(app.Unwrap());
            Runtime.SetDispatchTimeout(TDuration::Seconds(5));
            Edge = Runtime.AllocateEdgeActor();
            Pipe = Runtime.AllocateEdgeActor();
            Runtime.RegisterService(MakePipePerNodeCacheID(false), Pipe);
            if (!partitioning) {
                TKeyDesc::TPartitionInfo partition(ShardId);
                partition.Range.ConstructInPlace();
                partitioning = std::make_shared<TPartitioning>(TVector<TKeyDesc::TPartitionInfo>{partition}, 1);
            }
            Manager->SetIsolationLevel(NKqpProto::ISOLATION_LEVEL_SERIALIZABLE);
            Manager->SetTableMeta(TableId, {std::move(partitioning), {NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)}});
            Writer = StartBufferWriter(Runtime, Edge, Manager);
            auto settings = MakeBufferSinkSettings(Runtime, Writer, Manager->GetIsolationLevel());
            settings.SetEnableStreamWrite(streamWrite);
            Owner = Runtime.Register(new TSinkOwner(Callbacks, std::move(settings)));
        }

        ~TBufferedWriteFixture() {
            SetWriteActorSettings(MakeIntrusive<TWriteActorSettings>(Previous));
        }

        void Write(TVector<ui64> keys, TString value = "value", bool finished = true) {
            Runtime.Send(Owner, Edge, new TSinkOwner::TEvExecute(
                [keys = std::move(keys), value = std::move(value), finished](auto& sink, auto& factory) {
                    sink.SendData(MakeData(factory, keys, value), 0, Nothing(), finished);
                }), 0, /*viaActorSystem=*/true);
            UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvents::TEvWakeup>(Edge));
        }

        void WaitForSink() {
            Runtime.WaitFor("forward sink finished", [&] { return Callbacks.Finished || !Callbacks.Errors.Empty(); });
            UNIT_ASSERT_C(Callbacks.Errors.Empty(), Callbacks.Errors.ToOneLineString());
        }

        void Flush() {
            auto ev = MakeHolder<TEvKqpBuffer::TEvFlush>();
            ev->ExecuterActorId = Edge;
            Runtime.Send(Writer, Edge, ev.Release());
        }

        void Commit() {
            auto ev = MakeHolder<TEvKqpBuffer::TEvCommit>();
            ev->ExecuterActorId = Edge;
            ev->TxId = 99;
            Runtime.Send(Writer, Edge, ev.Release());
        }

        void CheckNoWrite() {
            Runtime.SimulateSleep(TDuration::MilliSeconds(1));
            for (const auto& event : Runtime.CaptureMailboxEvents(Pipe.Hint(), Pipe.NodeId())) {
                UNIT_ASSERT(event->GetTypeRewrite() != TEvPipeCache::EvForward);
            }
        }

        void ReplyWithWriteLock(const TEvPipeCache::TEvForward::TPtr& event) {
            const auto shard = event->Get()->TabletId;
            NKikimrDataEvents::TLock lock;
            lock.SetLockId(17);
            lock.SetDataShard(shard);
            lock.SetSchemeShard(TableId.PathId.OwnerId);
            lock.SetPathId(TableId.PathId.LocalPathId);
            lock.SetHasWrites(true);
            Runtime.Send(new IEventHandle(event->Sender, Pipe,
                NEvents::TDataEvents::TEvWriteResult::BuildCompleted(shard, 0, lock).release(), 0, event->Cookie));
        }

        void RejectWriteThenNotifyReady(const TEvPipeCache::TEvForward::TPtr& event) {
            const auto shard = event->Get()->TabletId;
            const auto& write = static_cast<const NEvents::TDataEvents::TEvWrite&>(*event->Get()->Ev);
            const auto seqNo = write.Record.GetOverloadSubscribe();
            auto overloaded = NEvents::TDataEvents::TEvWriteResult::BuildError(
                shard, 0, NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED, "Shard is overloaded");
            overloaded->Record.SetOverloadSubscribed(seqNo);
            Runtime.Send(new IEventHandle(event->Sender, Pipe, overloaded.release(), 0, event->Cookie));
            CheckNoWrite();
            Runtime.Send(new IEventHandle(event->Sender, Pipe, new TEvDataShard::TEvOverloadReady(shard, seqNo)));
        }

        void CompleteImmediateCommitWithLock() {
            auto final = Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(Pipe);
            UNIT_ASSERT(final);
            UNIT_ASSERT_VALUES_EQUAL(final->Get()->TabletId, ShardId);
            const auto& write = static_cast<const NEvents::TDataEvents::TEvWrite&>(*final->Get()->Ev);
            const auto& record = write.Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            UNIT_ASSERT(record.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Commit);
            UNIT_ASSERT_VALUES_EQUAL(record.OperationsSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(record.GetLocks().LocksSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(record.GetLocks().GetLocks(0).GetLockId(), 17);
            UNIT_ASSERT_VALUES_EQUAL(record.GetLocks().GetLocks(0).GetDataShard(), ShardId);
            Runtime.Send(new IEventHandle(final->Sender, Pipe,
                NEvents::TDataEvents::TEvWriteResult::BuildCompleted(ShardId, 99).release(), 0, final->Cookie));
            UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvKqpBuffer::TEvResult>(Edge));
            UNIT_ASSERT(Manager->IsTxFinished());
        }

        void StopSink() {
            Runtime.Send(Owner, Edge, new TEvents::TEvPoison());
            UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvents::TEvWakeup>(Edge));
        }
    };

    TEvPipeCache::TEvForward::TPtr GrabOrdinaryWrite(TBufferedWriteFixture& fixture, ui64 firstKey,
            ui32 count, size_t bytesPerOperation) {
        auto event = fixture.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(fixture.Pipe);
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->TabletId, ShardId);
        const auto& write = static_cast<const NEvents::TDataEvents::TEvWrite&>(*event->Get()->Ev);
        UNIT_ASSERT_VALUES_EQUAL(write.Record.GetLockTxId(), 17);
        UNIT_ASSERT_VALUES_EQUAL(write.Record.OperationsSize(), count);
        NEvWrite::TPayloadReader<NEvents::TDataEvents::TEvWrite> reader(write);
        for (const auto& operation : write.Record.GetOperations()) {
            const auto payload = reader.GetDataFromPayload(operation.GetPayloadIndex());
            UNIT_ASSERT_VALUES_EQUAL(payload.size(), bytesPerOperation);
            const TSerializedCellMatrix matrix(payload);
            UNIT_ASSERT_VALUES_EQUAL(matrix.GetRowCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(matrix.GetCell(0, 0).AsValue<ui64>(), firstKey++);
        }
        return event;
    }

    Y_UNIT_TEST_TWIN(FirstResolveWaitsForExplicitFlush, PayloadLimitEnabled) {
        TCallbacks secondCallbacks;
        TBufferedWriteFixture fixture(64_MB, 64_MB, {}, /*streamWrite=*/true, PayloadLimitEnabled);
        const auto partitioning = fixture.Manager->GetTableMeta(TableId).InitialPartitioning;
        fixture.Manager->SetTableMeta(TableId, {});
        const auto schemeCache = fixture.Runtime.AllocateEdgeActor();
        fixture.Runtime.RegisterService(MakeSchemeCacheID(), schemeCache);

        fixture.Write({1});
        auto resolve = fixture.Runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(schemeCache);
        UNIT_ASSERT(resolve);
        auto settings = MakeBufferSinkSettings(fixture.Runtime, fixture.Writer, fixture.Manager->GetIsolationLevel());
        settings.SetPriority(1);
        const auto secondOwner = fixture.Runtime.Register(new TSinkOwner(secondCallbacks, std::move(settings)));
        SendBufferFrame(fixture.Runtime, fixture.Edge, secondOwner, {2}, true);
        fixture.WaitForSink();
        fixture.Runtime.WaitFor("second sink finished", [&] {
            return secondCallbacks.Finished || !secondCallbacks.Errors.Empty();
        });
        UNIT_ASSERT_C(secondCallbacks.Errors.Empty(), secondCallbacks.Errors.ToOneLineString());

        // OnReady processes both closed tasks. Switching write tokens puts the first
        // row in the shard queue while the second row stays in the serializer.
        auto request = std::move(resolve->Get()->Request);
        UNIT_ASSERT_VALUES_EQUAL(request->ResultSet.size(), 1);
        auto& entry = request->ResultSet.front();
        entry.Status = NSchemeCache::TSchemeCacheRequest::EStatus::OkData;
        entry.KeyDescription->Partitioning = partitioning;
        fixture.Runtime.Send(resolve->Sender, schemeCache, new TEvTxProxySchemeCache::TEvResolveKeySetResult(request));
        fixture.CheckNoWrite();

        fixture.Flush();
        fixture.ReplyWithWriteLock(GrabOrdinaryWrite(fixture, 1, 2, 27));
        UNIT_ASSERT(fixture.Runtime.GrabEdgeEvent<TEvKqpBuffer::TEvResult>(fixture.Edge));
        fixture.Runtime.Send(fixture.Writer, fixture.Edge, new TEvKqpBuffer::TEvTerminate());
        fixture.StopSink();
        fixture.Runtime.Send(secondOwner, fixture.Edge, new TEvents::TEvPoison());
        UNIT_ASSERT(fixture.Runtime.GrabEdgeEvent<TEvents::TEvWakeup>(fixture.Edge));
    }

    void CheckBufferedPayloadOnExplicitFlush(ui64 payloadLimit, bool streamWrite, bool enablePayloadLimit = true) {
        // Eight one-row matrices hit the 64 MiB limit exactly.
        TBufferedWriteFixture fixture(payloadLimit, 128_MB, {}, streamWrite, enablePayloadLimit);
        fixture.Write({1, 2, 3, 4, 5, 6, 7, 8}, TString(8_MB - 22, 'x'), /*finished=*/false);
        fixture.Runtime.WaitFor("open frame acknowledged", [&] { return fixture.Callbacks.Resumes > 0; });
        fixture.CheckNoWrite();
        fixture.Write({9}, TString(8_MB - 22, 'y'));
        fixture.WaitForSink();
        fixture.CheckNoWrite();
        fixture.Flush();
        const bool limited = enablePayloadLimit && payloadLimit;
        auto first = GrabOrdinaryWrite(fixture, 1, limited ? 8 : 9, 8_MB);
        fixture.CheckNoWrite();
        fixture.ReplyWithWriteLock(first);
        if (limited) {
            auto tail = GrabOrdinaryWrite(fixture, 9, 1, 8_MB);
            fixture.ReplyWithWriteLock(tail);
        }
        UNIT_ASSERT(fixture.Runtime.GrabEdgeEvent<TEvKqpBuffer::TEvResult>(fixture.Edge));
        fixture.Runtime.Send(fixture.Writer, fixture.Edge, new TEvKqpBuffer::TEvTerminate());
        fixture.StopSink();
    }

    Y_UNIT_TEST_TWIN(PayloadLimitWaitsForExplicitFlush, StreamWrite) {
        CheckBufferedPayloadOnExplicitFlush(64_MB, StreamWrite);
    }

    Y_UNIT_TEST(PayloadLimitZeroSendsAllOperationsTogether) {
        CheckBufferedPayloadOnExplicitFlush(0, /*streamWrite=*/true);
    }

    Y_UNIT_TEST(PayloadLimitFlagOffSendsAllOperationsTogether) {
        CheckBufferedPayloadOnExplicitFlush(64_MB, /*streamWrite=*/true, /*enablePayloadLimit=*/false);
    }

    Y_UNIT_TEST_TWIN(PayloadLimitContinuesAfterMemoryPressureDrops, CommitBeforeFirstReply) {
        // Closing the input exactly fills the resident memory limit and starts a flush.
        const ui64 rowsMemory = 6 * sizeof(TCell) + 2 * LargeWriteValueBytes;
        TBufferedWriteFixture fixture(16_MB, rowsMemory);
        fixture.Write({1, 2}, TString(LargeWriteValueBytes, 'x'), /*finished=*/false);
        fixture.Write({3});
        fixture.WaitForSink();
        auto first = GrabOrdinaryWrite(fixture, 1, 2, LargeWriteValueBytes + 22);
        if (CommitBeforeFirstReply) {
            fixture.Commit();
        }
        fixture.CheckNoWrite();
        fixture.ReplyWithWriteLock(first);
        auto last = GrabOrdinaryWrite(fixture, 3, 1, 27);
        if (!CommitBeforeFirstReply) {
            fixture.Commit();
        }
        fixture.CheckNoWrite();
        fixture.ReplyWithWriteLock(last);
        fixture.CompleteImmediateCommitWithLock();
        fixture.StopSink();
    }

    Y_UNIT_TEST(PayloadLimitUsesCurrentAffectedRowsSettingForRetryAndNextWrite) {
        TCallbacks secondCallbacks;
        const ui64 rowsMemory = 6 * sizeof(TCell) + 2 * LargeWriteValueBytes;
        TBufferedWriteFixture fixture(16_MB, rowsMemory);
        fixture.Write({1, 2}, TString(LargeWriteValueBytes, 'x'), /*finished=*/false);
        fixture.Write({3});
        fixture.WaitForSink();
        auto first = GrabOrdinaryWrite(fixture, 1, 2, LargeWriteValueBytes + 22);
        const auto& firstWrite = static_cast<const NEvents::TDataEvents::TEvWrite&>(*first->Get()->Ev);
        UNIT_ASSERT(!firstWrite.Record.GetCollectAffectedRows());

        // Reuse the writer while the first portion is in flight. An empty sink changes
        // the setting without adding operations to the remaining portion.
        auto settings = MakeBufferSinkSettings(fixture.Runtime, fixture.Writer, fixture.Manager->GetIsolationLevel());
        settings.SetPriority(1);
        settings.SetCollectAffectedRows(true);
        const auto owner = fixture.Runtime.Register(new TSinkOwner(secondCallbacks, std::move(settings)));
        SendBufferFrame(fixture.Runtime, fixture.Edge, owner, {}, true);
        fixture.Runtime.WaitFor("second sink finished", [&] {
            return secondCallbacks.Finished || !secondCallbacks.Errors.Empty();
        });
        UNIT_ASSERT_C(secondCallbacks.Errors.Empty(), secondCallbacks.Errors.ToOneLineString());
        fixture.CheckNoWrite();

        fixture.RejectWriteThenNotifyReady(first);
        auto retry = GrabOrdinaryWrite(fixture, 1, 2, LargeWriteValueBytes + 22);
        UNIT_ASSERT_UNEQUAL(retry->Cookie, first->Cookie);
        const auto& retriedWrite = static_cast<const NEvents::TDataEvents::TEvWrite&>(*retry->Get()->Ev);
        UNIT_ASSERT(retriedWrite.Record.GetCollectAffectedRows());
        fixture.CheckNoWrite();

        fixture.ReplyWithWriteLock(retry);
        auto last = GrabOrdinaryWrite(fixture, 3, 1, 27);
        const auto& lastWrite = static_cast<const NEvents::TDataEvents::TEvWrite&>(*last->Get()->Ev);
        UNIT_ASSERT(lastWrite.Record.GetCollectAffectedRows());
        fixture.ReplyWithWriteLock(last);
        fixture.Commit();
        fixture.CompleteImmediateCommitWithLock();
        fixture.StopSink();
        fixture.Runtime.Send(owner, fixture.Edge, new TEvents::TEvPoison());
        UNIT_ASSERT(fixture.Runtime.GrabEdgeEvent<TEvents::TEvWakeup>(fixture.Edge));
    }

    void CheckZeroPayloadLimitWaitsForWriteReply(bool retryAfterOverload) {
        // Both cells are inline. At exactly the memory threshold the sink may finish with its WRITE in flight.
        TBufferedWriteFixture fixture(0, 2 * sizeof(TCell));
        fixture.Write({1});
        fixture.WaitForSink();
        auto pending = fixture.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(fixture.Pipe);
        UNIT_ASSERT(pending);
        UNIT_ASSERT_VALUES_EQUAL(pending->Get()->TabletId, ShardId);
        const auto& write = static_cast<const NEvents::TDataEvents::TEvWrite&>(*pending->Get()->Ev);
        UNIT_ASSERT_VALUES_EQUAL(write.Record.GetLockTxId(), 17);
        UNIT_ASSERT_VALUES_EQUAL(write.Record.OperationsSize(), 1);
        fixture.Commit();
        fixture.CheckNoWrite();

        if (retryAfterOverload) {
            const auto cookie = pending->Cookie;
            fixture.RejectWriteThenNotifyReady(pending);
            pending = fixture.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(fixture.Pipe);
            UNIT_ASSERT(pending);
            UNIT_ASSERT_VALUES_EQUAL(pending->Get()->TabletId, ShardId);
            UNIT_ASSERT_UNEQUAL(pending->Cookie, cookie);
            const auto& retried = static_cast<const NEvents::TDataEvents::TEvWrite&>(*pending->Get()->Ev);
            UNIT_ASSERT_VALUES_EQUAL(retried.Record.GetLockTxId(), 17);
            UNIT_ASSERT_VALUES_EQUAL(retried.Record.OperationsSize(), 1);
            fixture.CheckNoWrite();
        }

        fixture.ReplyWithWriteLock(pending);
        fixture.CompleteImmediateCommitWithLock();
        fixture.StopSink();
    }

    Y_UNIT_TEST(PayloadLimitZeroWaitsForWriteReplyBeforeCommit) {
        CheckZeroPayloadLimitWaitsForWriteReply(/* retryAfterOverload */ false);
    }

    Y_UNIT_TEST(PayloadLimitZeroRetriesOverloadedWriteBeforeCommit) {
        CheckZeroPayloadLimitWaitsForWriteReply(/* retryAfterOverload */ true);
    }

    Y_UNIT_TEST(PayloadLimitRejectsIndivisibleRow) {
        TBufferedWriteFixture fixture(16_MB, 64_MB);
        // Matrix header, two cell headers and a Uint64 key occupy 22 bytes.
        fixture.Write({1}, TString(16_MB - 21, 'x'));
        fixture.WaitForSink();
        fixture.Flush();
        const auto error = fixture.Runtime.GrabEdgeEvent<TEvKqpBuffer::TEvError>(fixture.Edge);
        UNIT_ASSERT(error);
        UNIT_ASSERT(error->Get()->StatusCode == NYql::NDqProto::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT_STRING_CONTAINS(error->Get()->Issues.ToOneLineString(),
            "requires 16777217 bytes, exceeding DataShardMaxWritePayloadBytes of 16777216");
        fixture.CheckNoWrite();
        fixture.Runtime.Send(fixture.Writer, fixture.Edge, new TEvKqpBuffer::TEvTerminate());
        fixture.StopSink();
    }

    Y_UNIT_TEST_TWIN(PayloadLimitDoesNotSplitCommit, Distributed) {
        constexpr ui64 limit = 16_MB;
        TBufferedWriteFixture fixture(limit, 64_MB, Distributed ? MakeSplitPartitioning() : nullptr);
        fixture.Write({1, 2}, TString(LargeWriteValueBytes, 'x'), /*finished=*/false);
        if (Distributed) {
            // Even a single row larger than the flush limit can go directly with PREPARE.
            fixture.Write({101}, TString(limit, 'y'), /*finished=*/false);
        }
        fixture.Write({3});
        fixture.WaitForSink();
        fixture.CheckNoWrite();
        fixture.Commit();

        THashSet<ui64> shards;
        for (size_t i = 0; i < (Distributed ? 2u : 1u); ++i) {
            auto ev = fixture.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(fixture.Pipe);
            UNIT_ASSERT(ev);
            const ui64 shard = ev->Get()->TabletId;
            UNIT_ASSERT(shards.insert(shard).second);
            const auto& write = static_cast<const NEvents::TDataEvents::TEvWrite&>(*ev->Get()->Ev);
            if (Distributed) {
                UNIT_ASSERT(shard == ReplacementShardId || shard == OtherShardId);
                UNIT_ASSERT_VALUES_EQUAL(write.Record.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_PREPARE);
                UNIT_ASSERT_VALUES_EQUAL(write.Record.GetTxId(), 99);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(shard, ShardId);
                UNIT_ASSERT_VALUES_EQUAL(write.Record.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
                UNIT_ASSERT(!write.Record.HasLockTxId());
            }
            const bool singleRow = shard == OtherShardId;
            UNIT_ASSERT_VALUES_EQUAL(write.Record.OperationsSize(), singleRow ? 1 : 3);
            NEvWrite::TPayloadReader<NEvents::TDataEvents::TEvWrite> reader(write);
            size_t bytes = 0;
            ui64 key = singleRow ? 101 : 1;
            for (const auto& operation : write.Record.GetOperations()) {
                const auto payload = reader.GetDataFromPayload(operation.GetPayloadIndex());
                bytes += payload.size();
                const TSerializedCellMatrix matrix(payload);
                UNIT_ASSERT_VALUES_EQUAL(matrix.GetRowCount(), 1);
                UNIT_ASSERT_VALUES_EQUAL(matrix.GetCell(0, 0).AsValue<ui64>(), key++);
            }
            UNIT_ASSERT(bytes > limit);
            if (!Distributed) {
                fixture.Runtime.Send(new IEventHandle(ev->Sender, fixture.Pipe,
                    NEvents::TDataEvents::TEvWriteResult::BuildCompleted(shard, 0).release(), 0, ev->Cookie));
                UNIT_ASSERT(fixture.Runtime.GrabEdgeEvent<TEvKqpBuffer::TEvResult>(fixture.Edge));
            }
        }
        fixture.CheckNoWrite();
        fixture.Runtime.Send(fixture.Writer, fixture.Edge, new TEvKqpBuffer::TEvTerminate());
        fixture.StopSink();
    }

    Y_UNIT_TEST(PayloadLimitDoesNotSplitFlushRequiredByDistributedInsert) {
        constexpr ui64 limit = 16_MB;
        TCallbacks inserts;
        TBufferedWriteFixture fixture(limit, 64_MB, MakeSplitPartitioning());
        fixture.Write({1, 101}, TString(limit, 'x'));
        fixture.WaitForSink();

        // A distributed INSERT makes the writer flush all its data before PREPARE.
        auto settings = MakeBufferSinkSettings(fixture.Runtime, fixture.Writer, fixture.Manager->GetIsolationLevel());
        settings.SetType(NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT);
        settings.SetPriority(1);
        const auto owner = fixture.Runtime.Register(new TSinkOwner(inserts, std::move(settings)));
        SendBufferFrame(fixture.Runtime, fixture.Edge, owner, {2, 102}, true);
        fixture.Runtime.WaitFor("insert sink finished", [&] { return inserts.Finished || !inserts.Errors.Empty(); });
        UNIT_ASSERT_C(inserts.Errors.Empty(), inserts.Errors.ToOneLineString());
        fixture.CheckNoWrite();
        fixture.Commit();

        THashSet<ui64> shards;
        for (size_t i = 0; i < 2; ++i) {
            auto ev = fixture.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(fixture.Pipe);
            UNIT_ASSERT(ev);
            const auto shard = ev->Get()->TabletId;
            UNIT_ASSERT(shard == ReplacementShardId || shard == OtherShardId);
            UNIT_ASSERT(shards.insert(shard).second);
            const auto& write = static_cast<const NEvents::TDataEvents::TEvWrite&>(*ev->Get()->Ev);
            UNIT_ASSERT_VALUES_EQUAL(write.Record.GetLockTxId(), 17);
            UNIT_ASSERT_VALUES_EQUAL(write.Record.OperationsSize(), 2);
            NEvWrite::TPayloadReader<NEvents::TDataEvents::TEvWrite> reader(write);
            UNIT_ASSERT(reader.GetDataFromPayload(write.Record.GetOperations(0).GetPayloadIndex()).size() > limit);
            fixture.ReplyWithWriteLock(ev);
        }
        while (!shards.empty()) {
            auto ev = fixture.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(fixture.Pipe);
            UNIT_ASSERT(ev);
            UNIT_ASSERT(shards.erase(ev->Get()->TabletId));
            const auto& write = static_cast<const NEvents::TDataEvents::TEvWrite&>(*ev->Get()->Ev);
            UNIT_ASSERT_VALUES_EQUAL(write.Record.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_PREPARE);
            UNIT_ASSERT_VALUES_EQUAL(write.Record.OperationsSize(), 0);
        }
        fixture.Runtime.Send(fixture.Writer, fixture.Edge, new TEvKqpBuffer::TEvTerminate());
        fixture.StopSink();
        fixture.Runtime.Send(owner, fixture.Edge, new TEvents::TEvPoison());
        UNIT_ASSERT(fixture.Runtime.GrabEdgeEvent<TEvents::TEvWakeup>(fixture.Edge));
    }

    Y_UNIT_TEST(LocalWriteWithSeqNumCommitsWithTransferDisabled) {
        CheckWriterResolveOutcome(EResolveOutcome::TransferDisabled, false);
    }

    Y_UNIT_TEST(SelfResolvedWriterCommitsWithoutStoredKeyTypes) {
        CheckWriterResolveOutcome(EResolveOutcome::MissingTableMetadata, false);
    }

    Y_UNIT_TEST(RetryResolveAllowsOtherShardWritesAndDelaysCommit) {
        using TEvWrite = NEvents::TDataEvents::TEvWrite;
        using TEvWriteResult = NEvents::TDataEvents::TEvWriteResult;
        const auto previousSettings = GetWriteActorSettings();
        Y_DEFER { SetWriteActorSettings(MakeIntrusive<TWriteActorSettings>(previousSettings)); };
        auto writeSettings = MakeIntrusive<TWriteActorSettings>(previousSettings);
        writeSettings->MaxWriteAttempts = 1;
        // MakeData uses two inline cells per row. The first six rows keep memory pressure until their ACK.
        writeSettings->InFlightMemoryLimitPerActorBytes = 5 * 2 * sizeof(TCell);
        SetWriteActorSettings(writeSettings);

        TTestActorRuntime runtime;
        TAppPrepare app;
        app.FeatureFlags.SetEnableDataShardUncommittedWriteSeqNum(true);
        runtime.Initialize(app.Unwrap());
        runtime.SetDispatchTimeout(TDuration::Seconds(5));
        const auto edge = runtime.AllocateEdgeActor();
        const auto schemeCache = runtime.AllocateEdgeActor();
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeSchemeCacheID(), schemeCache);
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipeCache);

        TKeyDesc::TPartitionInfo left(ShardId);
        left.Range.ConstructInPlace();
        left.Range->EndKeyPrefix = TSerializedCellVec(TVector<TCell>{TCell::Make(ui64(100))});
        TKeyDesc::TPartitionInfo right(OtherShardId);
        right.Range.ConstructInPlace();
        const auto partitioning = std::make_shared<TPartitioning>(TVector<TKeyDesc::TPartitionInfo>{left, right}, 1);
        auto manager = CreateKqpTransactionManager();
        manager->SetIsolationLevel(NKqpProto::ISOLATION_LEVEL_SERIALIZABLE);
        manager->SetHasSnapshot(true);
        manager->SetAllowVolatile(false);
        manager->SetTableMeta(TableId, {partitioning, {NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)}});

        auto alloc = std::make_shared<TScopedAlloc>(__LOCATION__);
        alloc->Release();
        auto counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>());
        TActorId buffer;
        runtime.Register(new TBufferWriterBootstrap({
            .SessionActorId = edge,
            .TxManager = manager,
            .Counters = counters,
            .TxProxyMon = counters->TxProxyMon,
            .Alloc = alloc,
        }, buffer));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));

        constexpr ui64 lockTxId = 17;
        constexpr ui64 commitTxId = 99;
        auto settings = MakeSettings(ETableKind::Row);
        ActorIdToProto(buffer, settings.MutableBufferActorId());
        settings.SetInconsistentTx(false);
        settings.SetLockTxId(lockTxId);
        settings.SetLockNodeId(runtime.GetNodeId());
        settings.SetLockMode(NKikimrDataEvents::PESSIMISTIC_NONE);
        settings.SetDisablePessimisticLocks(true);
        auto sendBatch = [&](TCallbacks& callbacks, i64 priority, TVector<ui64> keys) {
            settings.SetPriority(priority);
            const auto owner = runtime.Register(new TSinkOwner(callbacks, settings));
            runtime.Send(owner, edge, new TSinkOwner::TEvExecute([keys = std::move(keys)](auto& sink, auto& factory) {
                sink.SendData(MakeData(factory, keys), 0, Nothing(), true);
            }), 0, /* viaActorSystem */ true);
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
            return owner;
        };
        auto grabWrite = [&](ui64 shard) {
            auto write = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache, TDuration::Seconds(5));
            UNIT_ASSERT_C(write, "Expected the first WRITE to shard " << shard);
            UNIT_ASSERT_VALUES_EQUAL(write->Get()->TabletId, shard);
            const auto& record = static_cast<const TEvWrite&>(*write->Get()->Ev).Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            UNIT_ASSERT_VALUES_EQUAL(record.OperationsSize(), 1);
            UNIT_ASSERT(record.GetOperations(0).HasWriteSeqNum());
            UNIT_ASSERT_VALUES_EQUAL(record.GetOperations(0).GetWriteSeqNum().GetWriteSeqNum(), 1u);
            return write;
        };
        auto acknowledge = [&](const TEvPipeCache::TEvForward::TPtr& write) {
            const auto shard = write->Get()->TabletId;
            const auto& record = static_cast<const TEvWrite&>(*write->Get()->Ev).Record;
            const auto& seqNum = record.GetOperations(0).GetWriteSeqNum();
            auto result = TEvWriteResult::BuildCompleted(shard, record.GetTxId());
            result->AddTxLock(lockTxId, shard, 3, 4, TableId.PathId.OwnerId, TableId.PathId.LocalPathId, true,
                seqNum.GetWriterIndex(), seqNum.GetWriteSeqNum());
            runtime.Send(new IEventHandle(write->Sender, pipeCache, result.release(), 0, write->Cookie));
        };

        TCallbacks firstCallbacks;
        TCallbacks otherCallbacks;
        const auto firstOwner = sendBatch(firstCallbacks, 0, {1, 2, 3, 4, 5, 6});
        auto firstWrite = grabWrite(ShardId);
        runtime.Send(firstWrite->Sender, pipeCache, new TEvPipeCache::TEvDeliveryProblem(ShardId, /* notDelivered */ false));
        auto resolve = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(schemeCache);
        UNIT_ASSERT(resolve);
        UNIT_ASSERT_VALUES_EQUAL(resolve->Sender, firstWrite->Sender);

        // Memory pressure still drives the normal flush path while the first shard waits for routing.
        const auto otherOwner = sendBatch(otherCallbacks, 1, {101});
        auto otherWrite = grabWrite(OtherShardId);
        UNIT_ASSERT_VALUES_EQUAL(otherWrite->Sender, firstWrite->Sender);
        acknowledge(otherWrite);
        acknowledge(firstWrite);
        runtime.WaitFor("both sinks finish with the resolve held", [&] {
            return (firstCallbacks.Finished && otherCallbacks.Finished)
                || !firstCallbacks.Errors.Empty() || !otherCallbacks.Errors.Empty();
        });
        UNIT_ASSERT_C(firstCallbacks.Errors.Empty(), firstCallbacks.Errors.ToOneLineString());
        UNIT_ASSERT_C(otherCallbacks.Errors.Empty(), otherCallbacks.Errors.ToOneLineString());
        UNIT_ASSERT_VALUES_EQUAL(manager->GetLocks(ShardId).size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(manager->GetLocks(OtherShardId).size(), 1u);

        // All writes have their ACKs. Only the outstanding resolve can keep PREPARE from starting.
        auto commit = MakeHolder<TEvKqpBuffer::TEvCommit>();
        commit->ExecuterActorId = edge;
        commit->TxId = commitTxId;
        runtime.Send(buffer, edge, commit.Release());
        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT_C(runtime.CaptureMailboxEvents(pipeCache.Hint(), pipeCache.NodeId()).empty(),
            "PREPARE must wait for the pending resolve even when there are no more writes");

        auto request = std::move(resolve->Get()->Request);
        auto& entry = request->ResultSet.at(0);
        entry.Status = NSchemeCache::TSchemeCacheRequest::EStatus::OkData;
        entry.KeyDescription->Partitioning = partitioning;
        runtime.Send(resolve->Sender, schemeCache, new TEvTxProxySchemeCache::TEvResolveKeySetResult(request));
        THashSet<ui64> prepared;
        for (size_t i = 0; i < 2; ++i) {
            auto write = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache, TDuration::Seconds(5));
            UNIT_ASSERT(write);
            const auto& record = static_cast<const TEvWrite&>(*write->Get()->Ev).Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_PREPARE);
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), commitTxId);
            UNIT_ASSERT_VALUES_EQUAL(record.OperationsSize(), 0);
            prepared.insert(write->Get()->TabletId);
        }
        UNIT_ASSERT(prepared.contains(ShardId) && prepared.contains(OtherShardId));
        runtime.Send(buffer, edge, new TEvKqpBuffer::TEvTerminate());
        for (const auto& owner : {firstOwner, otherOwner}) {
            runtime.Send(owner, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        }
    }

    Y_UNIT_TEST(DeliveryProblemDoesNotSendBufferedBatchDuringCommitFlush) {
        using TEvWrite = NEvents::TDataEvents::TEvWrite;
        using TEvWriteResult = NEvents::TDataEvents::TEvWriteResult;
        const auto previousSettings = GetWriteActorSettings();
        Y_DEFER { SetWriteActorSettings(MakeIntrusive<TWriteActorSettings>(previousSettings)); };
        auto writeSettings = MakeIntrusive<TWriteActorSettings>(previousSettings);
        // MakeData uses two inline cells per row. Six rows trigger a flush, four fit in the buffer.
        writeSettings->InFlightMemoryLimitPerActorBytes = 5 * 2 * sizeof(TCell);
        writeSettings->StartRetryDelay = TDuration::MilliSeconds(1);
        writeSettings->MaxRetryDelay = TDuration::MilliSeconds(10);
        SetWriteActorSettings(writeSettings);

        TTestActorRuntime runtime;
        TAppPrepare app;
        app.FeatureFlags.SetEnableDataShardUncommittedWriteSeqNum(true);
        runtime.Initialize(app.Unwrap());
        runtime.SetDispatchTimeout(TDuration::Seconds(5));
        const auto edge = runtime.AllocateEdgeActor();
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipeCache);
        const TTableId otherTable(1, 3, 3);
        constexpr ui64 lockTxId = 17;
        constexpr ui64 commitTxId = 99;
        auto manager = CreateKqpTransactionManager();
        manager->SetIsolationLevel(NKqpProto::ISOLATION_LEVEL_SERIALIZABLE);
        manager->SetHasSnapshot(true);
        manager->SetAllowVolatile(false);
        for (const auto& [table, shard] : {std::pair{TableId, ShardId}, std::pair{otherTable, OtherShardId}}) {
            TKeyDesc::TPartitionInfo partition(shard);
            partition.Range.ConstructInPlace();
            manager->SetTableMeta(table, {std::make_shared<TPartitioning>(
                TVector<TKeyDesc::TPartitionInfo>{partition}, 1), {NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)}});
        }

        auto alloc = std::make_shared<TScopedAlloc>(__LOCATION__);
        alloc->Release();
        auto counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>());
        TActorId buffer;
        runtime.Register(new TBufferWriterBootstrap({
            .SessionActorId = edge,
            .TxManager = manager,
            .Counters = counters,
            .TxProxyMon = counters->TxProxyMon,
            .Alloc = alloc,
        }, buffer));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));

        auto sendBatch = [&](TCallbacks& callbacks, const TTableId& table, const char* path, i64 priority, TVector<ui64> keys) {
            auto settings = MakeSettings(ETableKind::Row);
            ActorIdToProto(buffer, settings.MutableBufferActorId());
            settings.MutableTable()->SetTableId(table.PathId.LocalPathId);
            settings.MutableTable()->SetPath(path);
            settings.SetPriority(priority);
            settings.SetInconsistentTx(false);
            settings.SetLockTxId(lockTxId);
            settings.SetLockNodeId(runtime.GetNodeId());
            settings.SetLockMode(NKikimrDataEvents::PESSIMISTIC_NONE);
            settings.SetDisablePessimisticLocks(true);
            const auto owner = runtime.Register(new TSinkOwner(callbacks, std::move(settings)));
            runtime.Send(owner, edge, new TSinkOwner::TEvExecute([keys = std::move(keys)](auto& sink, auto& factory) {
                sink.SendData(MakeData(factory, keys), 0, Nothing(), true);
            }), 0, /* viaActorSystem */ true);
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
            return owner;
        };
        auto waitForSink = [&](const TCallbacks& callbacks) {
            runtime.WaitFor("forward sink finished", [&] { return callbacks.Finished || !callbacks.Errors.Empty(); });
            UNIT_ASSERT_C(callbacks.Errors.Empty(), callbacks.Errors.ToOneLineString());
        };

        TCallbacks firstCallbacks;
        TCallbacks otherCallbacks;
        TCallbacks queuedCallbacks;
        const auto firstOwner = sendBatch(firstCallbacks, TableId, "/Root/Table", 0, {1, 2, 3});
        waitForSink(firstCallbacks);
        const auto otherOwner = sendBatch(otherCallbacks, otherTable, "/Root/OtherTable", 1, {1, 2, 3});
        auto firstWrite = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
        auto otherWrite = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
        UNIT_ASSERT(firstWrite && otherWrite);
        if (firstWrite->Get()->TabletId != ShardId) {
            firstWrite.Swap(otherWrite);
        }
        UNIT_ASSERT_VALUES_EQUAL(firstWrite->Get()->TabletId, ShardId);
        UNIT_ASSERT_VALUES_EQUAL(otherWrite->Get()->TabletId, OtherShardId);
        UNIT_ASSERT_UNEQUAL(firstWrite->Sender, otherWrite->Sender);
        const auto acknowledgeWrite = [&](const TEvPipeCache::TEvForward::TPtr& write, const TTableId& table) {
            const auto shard = write->Get()->TabletId;
            const auto& record = static_cast<const TEvWrite&>(*write->Get()->Ev).Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            UNIT_ASSERT_VALUES_EQUAL(record.OperationsSize(), 1);
            UNIT_ASSERT(record.GetOperations(0).HasWriteSeqNum());
            const auto& seqNum = record.GetOperations(0).GetWriteSeqNum();
            auto result = TEvWriteResult::BuildCompleted(shard, 0);
            result->AddTxLock(lockTxId, shard, 3, 4, table.PathId.OwnerId, table.PathId.LocalPathId, true,
                seqNum.GetWriterIndex(), seqNum.GetWriteSeqNum());
            runtime.Send(new IEventHandle(write->Sender, pipeCache, result.release(), 0, write->Cookie));
        };

        acknowledgeWrite(otherWrite, otherTable);
        waitForSink(otherCallbacks);
        const auto queuedOwner = sendBatch(queuedCallbacks, otherTable, "/Root/OtherTable", 2, {4});
        waitForSink(queuedCallbacks);

        auto commit = MakeHolder<TEvKqpBuffer::TEvCommit>();
        commit->ExecuterActorId = edge;
        commit->TxId = commitTxId;
        runtime.Send(buffer, edge, commit.Release());
        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        // The second writer still has its pipe subscription, but no outstanding WRITE.
        runtime.EnableScheduleForActor(otherWrite->Sender, true);
        runtime.Send(otherWrite->Sender, pipeCache, new TEvPipeCache::TEvDeliveryProblem(OtherShardId, false));
        runtime.SimulateSleep(TDuration::MilliSeconds(20));
        UNIT_ASSERT_C(runtime.CaptureMailboxEvents(pipeCache.Hint(), pipeCache.NodeId()).empty(),
            "A pipe failure must not send the queued batch before PREPARE");

        acknowledgeWrite(firstWrite, TableId);
        THashMap<ui64, std::pair<TActorId, ui64>> prepared;
        for (size_t i = 0; i < 2; ++i) {
            auto write = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
            UNIT_ASSERT(write);
            const auto shard = write->Get()->TabletId;
            UNIT_ASSERT(shard == ShardId || shard == OtherShardId);
            UNIT_ASSERT(prepared.emplace(shard, std::pair{write->Sender, write->Cookie}).second);
            const auto& event = static_cast<const TEvWrite&>(*write->Get()->Ev);
            UNIT_ASSERT_VALUES_EQUAL(event.Record.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_PREPARE);
            UNIT_ASSERT_VALUES_EQUAL(event.Record.GetTxId(), commitTxId);
            UNIT_ASSERT_VALUES_EQUAL(event.Record.OperationsSize(), shard == OtherShardId ? 1u : 0u);
            if (shard == OtherShardId) {
                UNIT_ASSERT_VALUES_EQUAL(write->Sender, otherWrite->Sender);
                const NEvWrite::TPayloadReader<TEvWrite> reader(event);
                const TSerializedCellMatrix rows(reader.GetDataFromPayload(event.Record.GetOperations(0).GetPayloadIndex()));
                UNIT_ASSERT_VALUES_EQUAL(rows.GetRowCount(), 1u);
                UNIT_ASSERT_VALUES_EQUAL(rows.GetCell(0, 0).AsValue<ui64>(), 4u);
            }
            auto result = MakeHolder<TEvWriteResult>();
            result->Record.SetOrigin(shard);
            result->Record.SetTxId(commitTxId);
            result->Record.SetStatus(NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
            result->Record.SetMinStep(100);
            result->Record.SetMaxStep(200);
            result->Record.AddDomainCoordinators(777);
            runtime.Send(new IEventHandle(write->Sender, pipeCache, result.Release(), 0, write->Cookie));
        }
        const auto proposal = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
        UNIT_ASSERT(proposal);
        UNIT_ASSERT_VALUES_EQUAL(proposal->Get()->Ev->Type(), TEvTxProxy::TEvProposeTransaction::EventType);
        for (const auto& [shard, delivery] : prepared) {
            const auto& [recipient, cookie] = delivery;
            runtime.Send(new IEventHandle(recipient, pipeCache,
                TEvWriteResult::BuildCompleted(shard, commitTxId).release(), 0, cookie));
        }
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvKqpBuffer::TEvResult>(edge));
        UNIT_ASSERT(manager->IsTxFinished());
        for (const auto& owner : {firstOwner, otherOwner, queuedOwner}) {
            runtime.Send(owner, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        }
    }

    void CheckLockTablesWithoutWriteActors(bool transfer, bool single = false) {
        TTestActorRuntime runtime;
        TAppPrepare app;
        app.FeatureFlags.SetEnableDataShardUncommittedWriteSeqNum(true);
        app.FeatureFlags.SetEnableDataShardLocksTransferOnSplit(transfer);
        runtime.Initialize(app.Unwrap());
        runtime.SetDispatchTimeout(TDuration::Seconds(5));
        const auto edge = runtime.AllocateEdgeActor();
        const auto schemeCache = runtime.AllocateEdgeActor();
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeSchemeCacheID(), schemeCache);
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipeCache);

        const TTableId otherTable(1, 3, 3);
        auto manager = CreateKqpTransactionManager();
        manager->SetIsolationLevel(NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW);
        manager->SetHasSnapshot(true);
        for (const auto& [table, shard] : {std::pair{TableId, ShardId}, std::pair{otherTable, OtherShardId}}) {
            if (single && shard != ShardId) {
                continue;
            }
            manager->AddShard(shard, false, "/Root/Table", table.PathId);
            manager->AddAction(shard, shard == ShardId
                ? IKqpTransactionManager::EAction::PESSIMISTIC_LOCK : IKqpTransactionManager::EAction::WRITE);
            NKikimrDataEvents::TLock lock;
            lock.SetLockId(17);
            lock.SetDataShard(shard);
            lock.SetCreatedOn(shard);
            lock.SetSchemeShard(table.PathId.OwnerId);
            lock.SetPathId(table.PathId.LocalPathId);
            lock.SetGeneration(3);
            lock.SetCounter(4);
            lock.SetHasWrites(!single);
            if (!single) {
                auto* seq = lock.AddWriteSeqNums();
                seq->SetWriterIndex(1);
                seq->SetWriteSeqNum(5);
            }
            UNIT_ASSERT(manager->AddLock(shard, lock));
        }
        // Without a writer the original external shards still validate their locks.
        auto alloc = std::make_shared<TScopedAlloc>(__LOCATION__);
        alloc->Release();
        auto counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>());
        TActorId writer;
        runtime.Register(new TBufferWriterBootstrap({
            .SessionActorId = edge,
            .TxManager = manager,
            .Counters = counters,
            .TxProxyMon = counters->TxProxyMon,
            .Alloc = alloc,
        }, writer));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge));
        auto commit = MakeHolder<TEvKqpBuffer::TEvCommit>();
        commit->ExecuterActorId = edge;
        commit->TxId = 99;
        runtime.Send(writer, edge, commit.Release());
        if (!transfer && !single) {
            // With transfer disabled, validation must stay on the original
            // tablets. A missing lock there must prevent coordinator planning.
            THashSet<ui64> requested;
            for (size_t i = 0; i < 2; ++i) {
                auto write = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
                UNIT_ASSERT(write);
                const ui64 shard = write->Get()->TabletId;
                UNIT_ASSERT(shard == ShardId || shard == OtherShardId);
                UNIT_ASSERT(requested.insert(shard).second);
                const auto& record = static_cast<const NEvents::TDataEvents::TEvWrite&>(*write->Get()->Ev).Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetLocks().LocksSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(record.GetLocks().GetLocks(0).GetDataShard(), shard);
            }
            auto rejected = MakeHolder<NEvents::TDataEvents::TEvWriteResult>();
            rejected->Record.SetOrigin(ShardId);
            rejected->Record.SetTxId(99);
            rejected->Record.SetStatus(NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED);
            runtime.Send(writer, pipeCache, rejected.Release());
            const auto error = runtime.GrabEdgeEvent<TEvKqpBuffer::TEvError>(edge);
            UNIT_ASSERT(error);
            UNIT_ASSERT(error->Get()->StatusCode == NYql::NDqProto::StatusIds::ABORTED);
            return;
        }
        THashSet<ui64> prepared;
        const size_t participants = single ? 1 : 2;
        for (size_t i = 0; i < participants; ++i) {
            auto write = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
            UNIT_ASSERT(write);
            const auto& record = static_cast<const NEvents::TDataEvents::TEvWrite&>(*write->Get()->Ev).Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_PREPARE);
            UNIT_ASSERT_VALUES_EQUAL(record.OperationsSize(), 0);
            UNIT_ASSERT(record.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Commit);
            UNIT_ASSERT_VALUES_EQUAL(record.GetLocks().LocksSize(), 1);
            const ui64 shard = write->Get()->TabletId;
            UNIT_ASSERT(shard == ShardId || (!single && shard == OtherShardId));
            UNIT_ASSERT(prepared.insert(shard).second);
            auto result = MakeHolder<NEvents::TDataEvents::TEvWriteResult>();
            result->Record.SetOrigin(shard);
            result->Record.SetTxId(99);
            result->Record.SetStatus(NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
            result->Record.SetMinStep(100);
            result->Record.SetMaxStep(200);
            result->Record.AddDomainCoordinators(777);
            runtime.Send(writer, pipeCache, result.Release());
        }
        auto proposal = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
        UNIT_ASSERT(proposal);
        UNIT_ASSERT_VALUES_EQUAL(proposal->Get()->Ev->Type(), TEvTxProxy::TEvProposeTransaction::EventType);
        const auto& transaction = static_cast<const TEvTxProxy::TEvProposeTransaction&>(*proposal->Get()->Ev).Record.GetTransaction();
        UNIT_ASSERT_VALUES_EQUAL(transaction.AffectedSetSize(), participants);
        for (const auto& affected : transaction.GetAffectedSet()) {
            UNIT_ASSERT(prepared.contains(affected.GetTabletId()));
            UNIT_ASSERT(affected.GetFlags() & IKqpTransactionManager::EAction::WRITE);
        }
        for (const ui64 shard : prepared) {
            runtime.Send(writer, pipeCache, NEvents::TDataEvents::TEvWriteResult::BuildCompleted(shard, 99).release());
        }
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvKqpBuffer::TEvResult>(edge));
        UNIT_ASSERT(manager->IsTxFinished());
    }

    Y_UNIT_TEST(ExternalLockTablesKeepOriginalParticipants) {
        CheckLockTablesWithoutWriteActors(true);
    }

    Y_UNIT_TEST(DisabledTransferKeepsOriginalLockParticipants) {
        CheckLockTablesWithoutWriteActors(false);
    }

    Y_UNIT_TEST(SingleExternalPessimisticLockCommitsThroughPrepare) {
        for (const bool transfer : {false, true}) {
            CheckLockTablesWithoutWriteActors(transfer, true);
        }
    }
}

Y_UNIT_TEST_SUITE(KqpLockLogging) {
    Y_UNIT_TEST(PreservesTextAndOrder) {
        NKikimrDataEvents::TEvWriteResult result;
        UNIT_ASSERT(FormatLocksForLog(result.GetTxLocks()).empty());

        result.AddTxLocks()->SetLockId(42);
        result.AddTxLocks()->SetLockId(7);
        UNIT_ASSERT_VALUES_EQUAL(
            FormatLocksForLog(result.GetTxLocks()),
            result.GetTxLocks(0).ShortDebugString() + result.GetTxLocks(1).ShortDebugString());
    }
}

Y_UNIT_TEST_SUITE(KqpBufferWrite) {
    using TCookies = TWriteTasksPlanner::TCookies;

    Y_UNIT_TEST(SerialWritersAndIndependentTable) {
        TWriteTasksPlanner planner;
        TCookies cookies;
        const TPathId a(1, 1), b(1, 2);
        constexpr size_t count = 2000;
        for (size_t i = 1; i < count; ++i) {
            planner.AddTask(i, 1, i, {a});
        }
        planner.AddTask(count, 1, count, {b});
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT(cookies.empty());
        planner.AddTask(0, 1, 0, {a});
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{0, count}));
        for (size_t i = 1; i < count; ++i) {
            planner.ReleaseTask(i - 1);
            planner.StartUnblockedTasks(cookies);
            UNIT_ASSERT_EQUAL(cookies, (TCookies{i}));
        }
        planner.ReleaseTask(count - 1);
        UNIT_ASSERT(!planner.GetPathOwner(a));
        UNIT_ASSERT_VALUES_EQUAL(planner.GetPathOwner(b).value(), count);
        planner.ReleaseTask(count);
        UNIT_ASSERT(!planner.GetPathOwner(b));
    }

    Y_UNIT_TEST(IndependentWritersResumeOnlyOnTheirOwnReply) {
        TWriteTasksPlanner planner;
        TCookies cookies;
        constexpr ui64 count = 256;
        for (ui64 i = 0; i < count; ++i) {
            planner.AddTask(i, 1, i, {TPathId(1, i + 1)});
        }
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_VALUES_EQUAL(cookies.size(), count);
        for (ui64 i = 0; i < count; ++i) {
            planner.TakeReadyTasks(planner.GetPathOwner(TPathId(1, i + 1)), false, cookies);
            UNIT_ASSERT_EQUAL(cookies, (TCookies{i}));
            planner.ReleaseTask(i);
        }
        UNIT_ASSERT(planner.IsEmpty());
    }

    Y_UNIT_TEST(MemoryPressureWakesOnlyTasksWithBufferedInput) {
        TWriteTasksPlanner planner;
        TCookies cookies;
        const TPathId a(1, 1), b(1, 2), c(1, 3);
        planner.AddTask(0, 1, 0, {a});
        planner.AddTask(1, 1, 1, {b});
        planner.AddTask(2, 1, 2, {c});
        planner.AddTask(3, 1, 3, {a});
        planner.StartUnblockedTasks(cookies);
        planner.MarkTaskBuffered(0);
        planner.MarkTaskBuffered(1);
        // A producer can send to the blocked fourth task. Its input waits for the path.
        planner.TakeReadyTasks(3, false, cookies);
        UNIT_ASSERT(cookies.empty());
        planner.TakeReadyTasks(0, true, cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{0, 1}));
        planner.TakeReadyTasks(std::nullopt, true, cookies);
        UNIT_ASSERT(cookies.empty());
        planner.ReleaseTask(0);
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{3}));
    }

    Y_UNIT_TEST(AlternatingIndexesWakeOnlyTheNextTableWriter) {
        TWriteTasksPlanner planner;
        TCookies cookies;
        const TPathId table(1, 1), indexA(1, 2), indexB(1, 3);
        constexpr ui64 count = 128;
        for (ui64 i = 0; i < count; ++i) {
            planner.AddTask(i, 1, i, {table, i % 2 == 0 ? indexA : indexB});
        }
        for (ui64 i = count; i < 2 * count; ++i) {
            planner.AddTask(i, 1, i, {table, indexA, indexB});
        }

        UNIT_ASSERT_VALUES_EQUAL(planner.StartUnblockedTasks(cookies), 2 * count);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{0}));
        for (ui64 i = 1; i < 2 * count; ++i) {
            planner.ReleaseTask(i - 1);
            // Starting the next writer must not revisit the tail waiting for the table.
            UNIT_ASSERT_VALUES_EQUAL(planner.StartUnblockedTasks(cookies), 1);
            UNIT_ASSERT_EQUAL(cookies, (TCookies{i}));
        }
        planner.ReleaseTask(2 * count - 1);
        UNIT_ASSERT(planner.IsEmpty());
    }

    Y_UNIT_TEST(MultiPathWriterWaitsForBothPaths) {
        TWriteTasksPlanner planner;
        TCookies cookies;
        const TPathId a(1, 1), b(1, 2);
        planner.AddTask(0, 1, 0, {b});
        planner.AddTask(1, 1, 1, {a, b});
        planner.AddTask(2, 1, 2, {a});
        // A task blocked on B leaves A available until it can acquire both paths.
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{0, 2}));
        planner.ReleaseTask(0);
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT(cookies.empty());
        planner.ReleaseTask(2);
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{1}));
        planner.ReleaseTask(1);
        planner.AddTask(3, 2, 0, {a});
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{3}));
    }

    Y_UNIT_TEST(FreePathWakesNextWaiter) {
        TWriteTasksPlanner planner;
        TCookies cookies;
        const TPathId a(1, 1), b(1, 2);
        planner.AddTask(0, 1, 0, {a});
        planner.AddTask(1, 1, 1, {b});
        planner.AddTask(2, 1, 2, {a, b});
        planner.AddTask(3, 1, 3, {a});
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{0, 1}));

        planner.ReleaseTask(0);
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{3}));

        planner.ReleaseTask(1);
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT(cookies.empty());
        planner.ReleaseTask(3);
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{2}));
        planner.ReleaseTask(2);
    }

    Y_UNIT_TEST(WideWriterRechecksPathsAcquiredWhileWaiting) {
        TWriteTasksPlanner planner;
        TCookies cookies;
        TWriteTasksPlanner::TPaths paths;
        constexpr ui64 count = 128;
        for (ui64 i = 0; i < count; ++i) {
            paths.emplace_back(1, i + 1);
            planner.AddTask(i, 1, i, {paths.back()});
        }
        planner.AddTask(count, 1, count, paths);
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_VALUES_EQUAL(cookies.size(), count);
        for (ui64 i = 0; i + 1 < count; ++i) {
            planner.ReleaseTask(i);
            planner.StartUnblockedTasks(cookies);
            UNIT_ASSERT(cookies.empty());
        }
        // The wide writer saw the first path free, then slept on the remaining ones.
        planner.AddTask(count + 1, 1, count + 1, {paths.front()});
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{count + 1}));
        planner.ReleaseTask(count - 1);
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT(cookies.empty());
        planner.ReleaseTask(count + 1);
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{count}));
        planner.ReleaseTask(count);
        UNIT_ASSERT(planner.IsEmpty());
    }

    Y_UNIT_TEST(SamePriorityProducersWaitForPath) {
        TWriteTasksPlanner planner;
        TCookies cookies;
        const TPathId table(1, 1);
        for (ui64 i = 0; i < 3; ++i) {
            planner.AddTask(i, 1, 0, {table});
            planner.StartUnblockedTasks(cookies);
            UNIT_ASSERT_EQUAL(cookies, (i == 0 ? TCookies{0} : TCookies{}));
        }
        for (ui64 i = 0; i < 3; ++i) {
            planner.ReleaseTask(i);
            planner.StartUnblockedTasks(cookies);
            UNIT_ASSERT_EQUAL(cookies, (i + 1 < 3 ? TCookies{i + 1} : TCookies{}));
        }
        UNIT_ASSERT(planner.IsEmpty());
    }

    Y_UNIT_TEST(NextExecutorCanArriveOutOfOrderBeforePreviousTasksFinish) {
        TWriteTasksPlanner planner;
        TCookies cookies;
        const TPathId table(1, 1);
        planner.AddTask(0, 17, 0, {table});
        planner.AddTask(1, 17, 1, {table});
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{0}));

        // The second executor registers its last sink first. Its priorities must
        // neither collide with the old waiters nor jump ahead of its own first sink.
        planner.AddTask(3, 23, 1, {table});
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT(cookies.empty());
        planner.AddTask(2, 23, 0, {table});
        planner.StartUnblockedTasks(cookies);
        for (ui64 i = 1; i < 4; ++i) {
            planner.ReleaseTask(i - 1);
            planner.StartUnblockedTasks(cookies);
            UNIT_ASSERT_EQUAL(cookies, (TCookies{i}));
        }
        planner.ReleaseTask(3);
        UNIT_ASSERT(planner.IsEmpty());
    }

    Y_UNIT_TEST(NextExecutorWaitsForFirstSinkAfterPreviousTasksFinish) {
        TWriteTasksPlanner planner;
        TCookies cookies;
        const TPathId a(1, 1);
        planner.AddTask(0, 1, 0, {a});
        planner.AddTask(1, 1, 1, {a});
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{0}));
        planner.ReleaseTask(0);
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{1}));
        planner.ReleaseTask(1);

        UNIT_ASSERT(planner.IsEmpty());
        planner.AddTask(2, 2, 1, {a});
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT(cookies.empty());
        UNIT_ASSERT(!planner.IsEmpty());
        planner.AddTask(3, 2, 0, {a});
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{3}));
        planner.ReleaseTask(3);
        planner.StartUnblockedTasks(cookies);
        UNIT_ASSERT_EQUAL(cookies, (TCookies{2}));
        planner.ReleaseTask(2);
        UNIT_ASSERT(planner.IsEmpty());
    }

    Y_UNIT_TEST(MergeExistingWriteStats) {
        NYql::NDqProto::TDqTaskStats result;
        auto* table = result.AddTables();
        table->SetTablePath("/A");
        table->SetWriteRows(2);
        NKqpProto::TKqpTaskExtraStats extra;
        extra.MutableLockStats()->AddBreakerQuerySpanIds(17);
        result.MutableExtra()->PackFrom(extra);

        TWriteStatsAccumulator stats(result);
        stats.Table("/A").SetReadRows(3);
        stats.Table("/B").SetWriteRows(1);
        stats.LockStats().SetBrokenAsVictim(1);
        stats.Finish();

        UNIT_ASSERT_VALUES_EQUAL(result.TablesSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(result.GetTables(0).GetWriteRows(), 2);
        UNIT_ASSERT_VALUES_EQUAL(result.GetTables(0).GetReadRows(), 3);
        UNIT_ASSERT_VALUES_EQUAL(result.GetTables(1).GetTablePath(), "/B");
        UNIT_ASSERT(result.GetExtra().UnpackTo(&extra));
        UNIT_ASSERT_VALUES_EQUAL(extra.GetLockStats().GetBrokenAsVictim(), 1);
        UNIT_ASSERT_VALUES_EQUAL(extra.GetLockStats().GetBreakerQuerySpanIds(0), 17);
    }
}

Y_UNIT_TEST_SUITE(KqpDirectWriteActor) {
    Y_UNIT_TEST(EmptyInputFinishesWithoutWrites) {
        for (auto kind : {ETableKind::Row, ETableKind::Column}) {
            TSinkFixture fixture(kind);
            fixture.Write(TVector<ui64>{}, Nothing(), true);
            fixture.AssertNoWrites();
            UNIT_ASSERT(fixture.Callbacks.Finished);
        }
    }

    Y_UNIT_TEST(RejectsMissingShardMapping) {
        // CLOUD_LOGS cannot assign rows with only one sharding column.
        TSinkFixture fixture(ETableKind::Column, 64_MB, {}, 5, false, {}, THashSharding::HASH_FUNCTION_CLOUD_LOGS);
        fixture.ExpectWriteError([](auto& sink, auto& factory) {
            sink.SendData(MakeData(factory, {42}), 0, Nothing(), true);
        }, "Expected a non-empty batch without a target shard to fail");

        UNIT_ASSERT_C(fixture.Callbacks.ErrorStatus == NYql::NDqProto::StatusIds::INTERNAL_ERROR,
            NYql::NDqProto::StatusIds_StatusCode_Name(fixture.Callbacks.ErrorStatus));
        UNIT_ASSERT_STRING_CONTAINS(fixture.Callbacks.Errors.ToOneLineString(), "No shards found for Arrow batch");
        UNIT_ASSERT(!fixture.Callbacks.Finished);
    }

    // These event-driven scenarios reproduce the stable-version failures.
    // Main retains in-flight column batches during re-resolution; the same tests
    // also verify checkpoint and backpressure behavior under that retry policy.
    Y_UNIT_TEST(ResumesAfterCheckpointFlushExhaustsSpace) {
        // Use the real Arrow batcher's logical size and capacity to put the
        // writer limit between its pre-flush and post-flush memory usage.
        i64 memoryLimit = 0;
        {
            auto alloc = std::make_shared<TScopedAlloc>(__LOCATION__);
            TMemoryUsageHolder memoryInfo("KqpDirectWriteActorTest");
            THolderFactory holderFactory(alloc->Ref(), memoryInfo);
            const auto settings = MakeSettings();
            const TVector<NKikimrKqp::TKqpColumnMetadataProto> columns(settings.GetColumns().begin(), settings.GetColumns().end());
            auto batcher = CreateColumnDataBatcher(columns, {0, 1}, alloc);
            batcher->AddData(MakeData(holderFactory, {1}));
            const auto batch = batcher->Build();
            UNIT_ASSERT(batch->GetMemory() > batch->GetSerializedMemory());
            memoryLimit = (batch->GetMemory() + batch->GetSerializedMemory()) / 2;
        }

        TSinkFixture fixture(ETableKind::Column, memoryLimit);
        fixture.Write(1, MakeCheckpoint(1));
        const auto original = fixture.GrabWrite();
        UNIT_ASSERT(fixture.GetFreeSpace() < 0);

        fixture.Retry(original);
        const auto retried = fixture.GrabWrite();
        UNIT_ASSERT(fixture.GetFreeSpace() < 0);
        UNIT_ASSERT(fixture.Callbacks.SavedCheckpoints.empty());
        const auto resumes = fixture.Callbacks.Resumes;

        fixture.Acknowledge(retried);
        UNIT_ASSERT(fixture.GetFreeSpace() > 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.Resumes, resumes + 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});
    }

    Y_UNIT_TEST(CheckpointFlushesAfterColumnResolve) {
        TSinkFixture fixture;
        fixture.Write(1, MakeCheckpoint(1));
        const auto original = fixture.GrabWrite();
        UNIT_ASSERT(fixture.GetFreeSpace() > 0);

        fixture.Retry(original);
        const auto retried = fixture.GrabWrite();
        UNIT_ASSERT(fixture.Callbacks.SavedCheckpoints.empty());
        fixture.Acknowledge(retried);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});
    }

    Y_UNIT_TEST(FinishedSinkFlushesCheckpointAfterColumnResolve) {
        TSinkFixture fixture;
        fixture.Write(1, MakeCheckpoint(1));
        const auto original = fixture.GrabWrite();
        // The finish flag belongs to data queued behind the pending checkpoint;
        // the underlying table writer must remain open until it consumes that data.
        fixture.Write(2, Nothing(), true);

        fixture.Retry(original);
        const auto retried = fixture.GrabWrite();
        UNIT_ASSERT(fixture.Callbacks.SavedCheckpoints.empty());
        UNIT_ASSERT(!fixture.Callbacks.Finished);
        fixture.Acknowledge(retried);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});
        UNIT_ASSERT(!fixture.Callbacks.Finished);

        const auto last = fixture.GrabWrite(2);
        fixture.Acknowledge(last);
        UNIT_ASSERT(fixture.Callbacks.Finished);
    }

    Y_UNIT_TEST(CheckpointsWaitForRetriedColumnWrites) {
        TSinkFixture fixture;
        fixture.Write(1, MakeCheckpoint(1));
        const auto original = fixture.GrabWrite();
        fixture.Write(2, MakeCheckpoint(2));

        // On stable, re-resolution moves the first checkpoint's data back into
        // unprepared Arrow batches. The checkpoint must still wait for its ACK.
        fixture.Retry(original);
        UNIT_ASSERT(fixture.Callbacks.SavedCheckpoints.empty());
        const auto retried = fixture.GrabWrite();
        fixture.Acknowledge(retried);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});
        // Main retains the original cookie; stable replaces it during resharding.
        // In either case a duplicate/stale ACK cannot complete the next checkpoint.
        fixture.Acknowledge(original);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});

        const auto second = fixture.GrabWrite(2);
        fixture.Acknowledge(second);
        const TVector<ui64> expected = {1, 2};
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, expected);
    }

    Y_UNIT_TEST(CheckpointWaitsForAllReplacementDataShards) {
        TSinkFixture fixture(ETableKind::Row);
        fixture.Write(TVector<ui64>{1, 3}, MakeCheckpoint(1));
        const auto original = fixture.GrabWrites({{ShardId, {1, 3}}}).at(ShardId);

        fixture.Retry(original, {{ReplacementShardId, 2}, {OtherShardId, Nothing()}});
        const auto replacements = fixture.GrabWrites({{ReplacementShardId, {1}}, {OtherShardId, {3}}});
        UNIT_ASSERT(fixture.Callbacks.SavedCheckpoints.empty());
        fixture.Acknowledge(original);
        UNIT_ASSERT(fixture.Callbacks.SavedCheckpoints.empty());
        fixture.Acknowledge(replacements.at(ReplacementShardId));
        UNIT_ASSERT(fixture.Callbacks.SavedCheckpoints.empty());
        fixture.Acknowledge(replacements.at(OtherShardId));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});
        fixture.AssertNoWrites();
    }

    Y_UNIT_TEST(CheckpointKeepsSurvivingDataShardInFlight) {
        TSinkFixture fixture(ETableKind::Row, 64_MB, {{ShardId, 10}, {OtherShardId, Nothing()}});
        fixture.Write(TVector<ui64>{1, 20}, MakeCheckpoint(1));
        const auto original = fixture.GrabWrites({{ShardId, {1}}, {OtherShardId, {20}}});

        fixture.Retry(original.at(ShardId), {{ReplacementShardId, 10}, {OtherShardId, Nothing()}});
        const auto replacement = fixture.GrabWrite(1, ReplacementShardId);
        fixture.AssertNoWrites();
        fixture.Acknowledge(replacement);
        UNIT_ASSERT(fixture.Callbacks.SavedCheckpoints.empty());
        fixture.Acknowledge(original.at(ShardId));
        UNIT_ASSERT(fixture.Callbacks.SavedCheckpoints.empty());
        fixture.Acknowledge(original.at(OtherShardId));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});
        fixture.AssertNoWrites();
    }

    Y_UNIT_TEST(FinishedSinkCompletesCheckpointAfterDataShardDeletion) {
        TSinkFixture fixture(ETableKind::Row);
        fixture.Write(1, MakeCheckpoint(1));
        const auto original = fixture.GrabWrite();
        fixture.Write(2, Nothing(), true);

        fixture.Retry(original, {{ReplacementShardId, Nothing()}});
        const auto replacement = fixture.GrabWrite(1, ReplacementShardId);
        UNIT_ASSERT(fixture.Callbacks.SavedCheckpoints.empty());
        UNIT_ASSERT(!fixture.Callbacks.Finished);
        fixture.Acknowledge(replacement);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});
        UNIT_ASSERT(!fixture.Callbacks.Finished);
        const auto last = fixture.GrabWrite(2, ReplacementShardId);
        fixture.Acknowledge(last);
        UNIT_ASSERT(fixture.Callbacks.Finished);
    }

    Y_UNIT_TEST(ClosedWriterFinishesAfterDataShardDeletion) {
        TSinkFixture fixture(ETableKind::Row);
        fixture.Write(1, Nothing(), true);
        const auto original = fixture.GrabWrite();

        fixture.Retry(original, {{ReplacementShardId, Nothing()}});
        const auto replacement = fixture.GrabWrite(1, ReplacementShardId);
        UNIT_ASSERT(!fixture.Callbacks.Finished);
        fixture.Acknowledge(original);
        UNIT_ASSERT(!fixture.Callbacks.Finished);
        fixture.Acknowledge(replacement);
        UNIT_ASSERT(fixture.Callbacks.Finished);
    }

    // A late retryable rejection of a superseded message (the resend carries
    // a fresh cookie) must be dropped by the cookie filter instead of failing
    // the query or burning the resend budget; the query then completes on the
    // resend's own result.
    Y_UNIT_TEST(LateSupersededRetryableResultIsDropped) {
        using TResult = NKikimrDataEvents::TEvWriteResult;
        for (auto status : {TResult::STATUS_OVERLOADED, TResult::STATUS_WRONG_SHARD_STATE}) {
            TSinkFixture fixture;
            fixture.Write(1, Nothing(), true);
            const auto original = fixture.GrabWrite();

            fixture.Retry(original);
            const auto retried = fixture.GrabWrite();

            fixture.FailWrite(original, status);
            UNIT_ASSERT(fixture.Callbacks.Errors.Empty());
            UNIT_ASSERT(!fixture.Callbacks.Finished);

            fixture.Acknowledge(retried);
            UNIT_ASSERT(fixture.Callbacks.Finished);
            UNIT_ASSERT(fixture.Callbacks.Errors.Empty());
        }
    }

    // A late fatal error of a superseded message must fail the query
    // immediately instead of being dropped: the latest attempt would hit the
    // same shard-side problem, so waiting for its answer only delays the
    // inevitable failure.
    Y_UNIT_TEST(LateSupersededFatalResultFailsImmediately) {
        TSinkFixture fixture;
        fixture.Write(1, Nothing(), true);
        const auto original = fixture.GrabWrite();

        fixture.Retry(original);
        const auto retried = fixture.GrabWrite();

        fixture.FailWriteTerminally(original, NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED);
        UNIT_ASSERT(!fixture.Callbacks.Finished);
    }

    Y_UNIT_TEST(ResumesAfterDataShardReplacementFreesSpace) {
        TSinkFixture fixture(ETableKind::Row, 1);
        fixture.Write(1, MakeCheckpoint(1));
        const auto original = fixture.GrabWrite();
        UNIT_ASSERT(fixture.GetFreeSpace() < 0);

        fixture.Retry(original, {{ReplacementShardId, Nothing()}});
        const auto replacement = fixture.GrabWrite(1, ReplacementShardId);
        UNIT_ASSERT(fixture.GetFreeSpace() < 0);
        const auto resumes = fixture.Callbacks.Resumes;
        fixture.Acknowledge(replacement);
        UNIT_ASSERT(fixture.GetFreeSpace() > 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.Resumes, resumes + 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});
    }

    const NKikimrDataEvents::TEvWriteResult::EStatus OverloadStatuses[] = {
        NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED,
        NKikimrDataEvents::TEvWriteResult::STATUS_DISK_GROUP_OUT_OF_SPACE,
    };

    Y_UNIT_TEST(OverloadWithoutSubscriptionRetriesAndRecovers) {
        for (const auto status : OverloadStatuses) {
            TSinkFixture fixture;
            fixture.Write(1, MakeCheckpoint(1));
            const auto original = fixture.GrabWrite();

            fixture.FailWrite(original, status);
            fixture.Resolve();
            const auto retried = fixture.GrabWrite();
            fixture.Acknowledge(retried);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});
        }
    }

    Y_UNIT_TEST(OverloadWithoutSubscriptionFailsAfterRetryBudget) {
        for (const auto status : OverloadStatuses) {
            TSinkFixture fixture(ETableKind::Column, 64_MB, {{ShardId, Nothing()}}, 1);
            fixture.Write(1, MakeCheckpoint(1));
            const auto original = fixture.GrabWrite();

            fixture.FailWrite(original, status);
            fixture.Resolve();
            const auto retried = fixture.GrabWrite();
            fixture.FailWriteTerminally(retried, status);
        }
    }

    // An acknowledged overload subscription (a probability rejection whose reply
    // round-trips the request cookie) must only make the sink wait for
    // TEvOverloadReady: the still-unacknowledged batch keeps its accumulated
    // send attempts, so the bounded retry budget is not silently refilled and a
    // later retry trigger re-resolves instead of resending at attempt zero.
    Y_UNIT_TEST(SubscribedOverloadRejectionPreservesRetryBudget) {
        TSinkFixture fixture; // MaxWriteAttempts = 1
        fixture.Write(1, MakeCheckpoint(1));
        const auto original = fixture.GrabWrite();

        fixture.FailWriteSubscribed(original);
        UNIT_ASSERT(fixture.Callbacks.Errors.Empty());
        fixture.AssertNoWrites();

        // The single attempt is still spent, so the retry trigger must take the
        // budget-exhausted re-resolve path rather than resend immediately.
        fixture.Retry(original);
        const auto retried = fixture.GrabWrite();
        fixture.Acknowledge(retried);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});
    }

    // After an acknowledged overload subscription the sink must resend exactly
    // once TEvOverloadReady arrives (and not before), so a stalled overloaded
    // shard neither gets hammered nor stalls the writer forever.
    Y_UNIT_TEST(SubscribedOverloadRejectionWaitsForShardReady) {
        TSinkFixture fixture;
        fixture.Write(1, MakeCheckpoint(1));
        const auto original = fixture.GrabWrite();

        fixture.FailWriteSubscribed(original);
        fixture.AssertNoWrites();

        fixture.ShardReady(original);
        const auto retried = fixture.GrabWrite();
        fixture.Acknowledge(retried);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});
    }

    Y_UNIT_TEST_TWIN(StreamingQuerySinkCounters, EnableCounters) {
        const TString queryPath = "/Root/streaming_query";
        TSinkFixture fixture(ETableKind::Row, 64_MB, {{ShardId, Nothing()}}, 5, EnableCounters, {{"query_path", queryPath}});
        const auto tracker = fixture.GetSinkCounters();
        if (!EnableCounters) {
            UNIT_ASSERT(!tracker);
            return;
        }
        UNIT_ASSERT(tracker);
        const auto sink = tracker->FindSubgroup("sink", "TableSink");
        UNIT_ASSERT(sink);
        const auto query = sink->FindSubgroup("path", queryPath);
        UNIT_ASSERT(query);
        const auto counter = query->FindCounter("InFlyCheckpoints");
        UNIT_ASSERT(counter);
        UNIT_ASSERT_VALUES_EQUAL(counter->Val(), 0);
        const auto egressDataRate = query->FindCounter("EgressDataRate");
        UNIT_ASSERT(egressDataRate);
        UNIT_ASSERT_VALUES_EQUAL(egressDataRate->Val(), 0);

        fixture.Write(1, MakeCheckpoint(1));
        const auto write = fixture.GrabWrite();
        UNIT_ASSERT_VALUES_EQUAL(counter->Val(), 1);

        // A checkpoint queued behind the active one must not increase the gauge.
        fixture.Write(2, MakeCheckpoint(2));
        UNIT_ASSERT_VALUES_EQUAL(counter->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(egressDataRate->Val(), 0);
        fixture.Acknowledge(write);
        const auto firstWriteBytes = egressDataRate->Val();
        UNIT_ASSERT(firstWriteBytes > 0);
        fixture.Execute([&](auto& sink, auto&) {
            UNIT_ASSERT_VALUES_EQUAL(firstWriteBytes, sink.GetEgressStats().Bytes);
        });
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, TVector<ui64>{1});
        const auto secondWrite = fixture.GrabWrite(2);
        UNIT_ASSERT_VALUES_EQUAL(counter->Val(), 1);
        fixture.Acknowledge(secondWrite);
        UNIT_ASSERT(egressDataRate->Val() > firstWriteBytes);
        fixture.Execute([&](auto& sink, auto&) {
            UNIT_ASSERT_VALUES_EQUAL(egressDataRate->Val(), sink.GetEgressStats().Bytes);
        });
        UNIT_ASSERT_VALUES_EQUAL(fixture.Callbacks.SavedCheckpoints, (TVector<ui64>{1, 2}));
        UNIT_ASSERT_VALUES_EQUAL(counter->Val(), 0);
    }

    Y_UNIT_TEST(NoSinkCountersForRegularQuery) {
        TSinkFixture fixture(ETableKind::Row, 64_MB, {{ShardId, Nothing()}}, 5, true);
        UNIT_ASSERT(!fixture.GetSinkCounters());
    }
}

} // namespace NKikimr::NKqp
