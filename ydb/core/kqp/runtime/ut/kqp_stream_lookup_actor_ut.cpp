#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/kqp/common/kqp_shard_meta.h>
#include <ydb/core/kqp/query_data/kqp_query_data.h>
#include <ydb/core/kqp/runtime/kqp_read_iterator_common.h>
#include <ydb/core/kqp/runtime/kqp_stream_lookup_actor.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>

#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>

namespace NKikimr::NKqp {
namespace {

using namespace NActors;
using namespace NMiniKQL;
using namespace NYql::NDq;
using TResolve = TEvTxProxySchemeCache::TEvResolveKeySet;
using TForward = TEvPipeCache::TEvForward;
using TLockResult = NEvents::TDataEvents::TEvLockRowsResult;
using TStatus = NKikimrDataEvents::TEvLockRowsResult;

class TKeyStream : public TComputationValue<TKeyStream> {
public:
    TKeyStream(TMemoryUsageInfo* memInfo, const THolderFactory& factory, TVector<ui64> keys)
        : TComputationValue(memInfo)
        , Factory(factory)
        , Keys(std::move(keys))
    {}

    NUdf::EFetchStatus Fetch(NUdf::TUnboxedValue& row) override {
        if (Pos == Keys.size()) {
            return NUdf::EFetchStatus::Finish;
        }
        NUdf::TUnboxedValue* cells = nullptr;
        row = Factory.CreateDirectArrayHolder(1, cells);
        cells[0] = NUdf::TUnboxedValuePod(Keys[Pos++]);
        return NUdf::EFetchStatus::Ok;
    }

private:
    const THolderFactory& Factory;
    TVector<ui64> Keys;
    size_t Pos = 0;
};

struct TEvLookupFinished : TEventLocal<TEvLookupFinished, EventSpaceBegin(TEvents::ES_PRIVATE)> {
    NKikimrTxDataShard::TEvKqpInputActorResultInfo Info;
};

class TLookupOwner : public TActorBootstrapped<TLookupOwner> {
public:
    TLookupOwner(TActorId edge, TVector<ui64> keys, TTxAllocatorState& allocState)
        : Edge(edge)
        , Keys(std::move(keys))
        , AllocState(allocState)
    {}

    void Bootstrap() {
        auto guard = AllocState.TypeEnv.BindAllocator();
        NKikimrKqp::TKqpStreamLookupSettings settings;
        settings.MutableTable()->SetOwnerId(1);
        settings.MutableTable()->SetTableId(2);
        settings.MutableTable()->SetVersion(3);
        settings.MutableTable()->SetPath("/Root/T");
        auto* key = settings.AddKeyColumns();
        key->SetId(1);
        key->SetName("k");
        key->SetTypeId(NScheme::NTypeIds::Uint64);
        *settings.AddInputColumns() = *key;
        *settings.AddColumns() = *key;
        settings.SetLookupStrategy(NKqpProto::LOCK_AND_LOOKUP);
        settings.SetIsolationLevel(NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW);
        settings.SetLockMode(NKikimrDataEvents::PESSIMISTIC_NONE);
        settings.SetLockTxId(42);
        settings.SetLockNodeId(SelfId().NodeId());
        settings.SetAllowInconsistentReads(true);
        settings.MutableSnapshot()->SetStep(10);
        settings.MutableSnapshot()->SetTxId(1);

        const THashMap<TString, TString> params;
        const NYql::NDqProto::TTaskInput desc;
        auto& factory = AllocState.HolderFactory;
        auto [input, actor] = CreateStreamLookupActor({
            .InputDesc = desc, .InputIndex = 0, .StatsLevel = TCollectStatsLevel::None,
            .TxId = ui64(42), .TaskId = 1, .TransformInput = factory.Create<TKeyStream>(factory, std::move(Keys)),
            .SecureParams = params, .TaskParams = params, .ComputeActorId = SelfId(), .TaskCounters = {},
            .TypeEnv = AllocState.TypeEnv, .HolderFactory = factory, .Alloc = AllocState.Alloc, .TraceId = {},
        }, std::move(settings), MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>()), nullptr);
        Input = input;
        RegisterWithSameMailbox(actor);
        Become(&TLookupOwner::StateWork);
    }

private:
    STRICT_STFUNC(StateWork,
        hFunc(IDqComputeActorAsyncInput::TEvNewAsyncInputDataArrived, Poll);
        hFunc(IDqComputeActorAsyncInput::TEvAsyncInputError, Fail);
    )

    void Poll(IDqComputeActorAsyncInput::TEvNewAsyncInputDataArrived::TPtr&) {
        auto guard = AllocState.TypeEnv.BindAllocator();
        TUnboxedValueBatch batch;
        TMaybe<TInstant> watermark;
        bool finished = false;
        Input->GetAsyncInputData(batch, watermark, finished, 1_MB);
        if (finished) {
            auto done = MakeHolder<TEvLookupFinished>();
            UNIT_ASSERT(Input->ExtraData()->UnpackTo(&done->Info));
            Input->PassAway();
            Send(Edge, done.Release());
            PassAway();
        }
    }

    void Fail(IDqComputeActorAsyncInput::TEvAsyncInputError::TPtr& ev) {
        UNIT_FAIL(ev->Get()->Issues.ToOneLineString());
    }

    const TActorId Edge;
    TVector<ui64> Keys;
    TTxAllocatorState& AllocState;
    IDqComputeActorAsyncInput* Input = nullptr;
};

struct TLookupFixture {
    // The lookup actor can release MiniKQL values during runtime teardown.
    TTxAllocatorState AllocState{nullptr, nullptr, nullptr};
    TTestActorRuntime Runtime;
    TActorId Edge;
    TActorId SchemeCache;
    TActorId PipeCache;

    explicit TLookupFixture(TVector<ui64> keys) {
        TAppPrepare app;
        app.FeatureFlags.SetEnableDataShardUncommittedWriteSeqNum(true);
        Runtime.Initialize(app.Unwrap());
        Runtime.SetDispatchTimeout(TDuration::Seconds(5));
        Edge = Runtime.AllocateEdgeActor();
        SchemeCache = Runtime.AllocateEdgeActor();
        PipeCache = Runtime.AllocateEdgeActor();
        Runtime.RegisterService(MakeSchemeCacheID(), SchemeCache);
        Runtime.RegisterService(MakePipePerNodeCacheID(false), PipeCache);
        Runtime.Register(new TLookupOwner(Edge, std::move(keys), AllocState));
    }

    TPartitioning::TCPtr Resolve(TResolve::TPtr ev, ui64 version) {
        TVector<TKeyDesc::TPartitionInfo> shards;
        for (ui64 key = 1; key <= 3; ++key) {
            auto& shard = shards.emplace_back(100 + key);
            shard.Range.ConstructInPlace();
            shard.Range->IsInclusive = false;
            if (key < 3) {
                shard.Range->EndKeyPrefix = TSerializedCellVec(TVector<TCell>{TCell::Make(key + 1)});
            }
        }
        auto partitioning = std::make_shared<TPartitioning>(std::move(shards), version);
        auto request = std::move(ev->Get()->Request);
        request->ResultSet.at(0).Status = NSchemeCache::TSchemeCacheRequest::EStatus::OkData;
        request->ResultSet.at(0).KeyDescription->Partitioning = partitioning;
        Runtime.Send(ev->Sender, SchemeCache, new TEvTxProxySchemeCache::TEvResolveKeySetResult(request));
        return partitioning;
    }

    TForward::TPtr NextLock() {
        auto ev = Runtime.GrabEdgeEvent<TForward>(PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Ev->Type(), NEvents::TDataEvents::TEvLockRows::EventType);
        return ev;
    }

    void Reply(const TForward::TPtr& ev, TStatus::EStatus status = TStatus::STATUS_SUCCESS) {
        const auto shard = ev->Get()->TabletId;
        const auto& lock = static_cast<const NEvents::TDataEvents::TEvLockRows&>(*ev->Get()->Ev);
        auto result = MakeHolder<TLockResult>(shard, lock.Record.GetRequestId(), status);
        if (status == TStatus::STATUS_SUCCESS) {
            result->Record.AddLockedKeys(0);
            result->AddLock(42, shard, 1, 1, 1, 2, true);
        }
        Runtime.Send(ev->Sender, PipeCache, result.Release());
    }

    void CheckResult(ui64 shard, const TPartitioning::TCPtr& original) {
        const auto result = Runtime.GrabEdgeEvent<TEvLookupFinished>(Edge);
        const auto& info = result->Get()->Info;
        UNIT_ASSERT(AnyOf(info.GetLocks(), [shard](const auto& lock) { return lock.GetCreatedOn() == shard; }));
        for (const auto& meta : info.GetShardPartitioningInfo()) {
            if (meta.GetShardId() == shard) {
                UNIT_ASSERT_VALUES_EQUAL(meta.GetPartitioningVersion(), original->GetVersion());
                UNIT_ASSERT_VALUES_EQUAL(meta.GetTableId().GetOwnerId(), 1);
                UNIT_ASSERT_VALUES_EQUAL(meta.GetTableId().GetTableId(), 2);
                UNIT_ASSERT_VALUES_EQUAL(meta.GetTableId().GetSchemaVersion(), 3);
                const auto expected = MakeShardMeta(TPathId(1, 2), original, shard, 1);
                UNIT_ASSERT(meta.HasBorders());
                UNIT_ASSERT(SameBorders(ToShardMeta(meta).Borders, expected.Borders));
                return;
            }
        }
        UNIT_FAIL("Missing partitioning metadata for locked shard " << shard);
    }
};

} // namespace

Y_UNIT_TEST_SUITE(KqpStreamLookupActor) {
    Y_UNIT_TEST(LockBordersWithZeroPartitioningVersion) {
        TLookupFixture f({2});
        const auto original = f.Resolve(f.Runtime.GrabEdgeEvent<TResolve>(f.SchemeCache), 0);
        const auto lock = f.NextLock();
        UNIT_ASSERT_VALUES_EQUAL(lock->Get()->TabletId, 102);
        f.Reply(lock);
        f.CheckResult(102, original);
    }

    Y_UNIT_TEST(FirstLockSendDuringReresolveKeepsOriginalBorders) {
        auto settings = MakeIntrusive<TIteratorReadBackoffSettings>();
        settings->MaxInFlightLocksStreamLookup = 2;
        settings->MaxShardAttempts = 0;
        SetReadIteratorBackoffSettings(settings);
        Y_DEFER { SetReadIteratorBackoffSettings(MakeIntrusive<TIteratorReadBackoffSettings>()); };

        TLookupFixture f({1, 2, 3});
        const auto original = f.Resolve(f.Runtime.GrabEdgeEvent<TResolve>(f.SchemeCache), 7);
        const auto first = f.NextLock();
        const auto second = f.NextLock();
        f.Reply(first, TStatus::STATUS_OVERLOADED);
        auto reresolve = f.Runtime.GrabEdgeEvent<TResolve>(f.SchemeCache);

        // Hold the scheme-cache reply until the queued request has actually left the actor.
        f.Reply(second);
        const auto third = f.NextLock();
        const auto shard = third->Get()->TabletId;
        UNIT_ASSERT(shard != first->Get()->TabletId && shard != second->Get()->TabletId);
        f.Reply(third);
        f.Resolve(std::move(reresolve), 8);
        const auto retry = f.NextLock();
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->TabletId, first->Get()->TabletId);
        f.Reply(retry);
        f.CheckResult(shard, original);
    }
}

} // namespace NKikimr::NKqp
