#include <ydb/core/tx/replication/controller/dst_schema_changer.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <functional>
#include <utility>

namespace NKikimr::NReplication::NController {

namespace {

class TMockAsyncTestRuntime final : public NActors::TTestActorRuntimeBase {
public:
    TMockAsyncTestRuntime() {
        SetScheduledEventFilter([](auto&&, auto&&, auto&&, auto&&) {
            return false;
        });
        InitNodes();
        AppendToLogSettings(
            NKikimrServices::EServiceKikimr_MIN,
            NKikimrServices::EServiceKikimr_MAX,
            NKikimrServices::EServiceKikimr_Name<NActors::NLog::EComponent>);
        IsInitialized = true;
    }
};

constexpr ui32 EvOutcomeId = EventSpaceBegin(NActors::TEvents::ES_USERSPACE) + 513;

struct TEvOutcome final : public NActors::TEventLocal<TEvOutcome, EvOutcomeId> {
    NGenerated::TDstSchemaChangerOutcome Outcome;

    explicit TEvOutcome(NGenerated::TDstSchemaChangerOutcome outcome)
        : Outcome(std::move(outcome))
    {
    }
};

class TAsyncRunnerActor final : public NActors::TActorBootstrapped<TAsyncRunnerActor> {
public:
    using TCallback = std::function<NActors::async<NGenerated::TDstSchemaChangerOutcome>()>;

    TAsyncRunnerActor(NActors::TActorId replyTo, TCallback callback)
        : ReplyTo(replyTo)
        , Callback(std::move(callback))
    {
    }

    void Bootstrap() {
        Become(&TAsyncRunnerActor::StateWork);
        RunCallback();
    }

private:
    STRICT_STFUNC(StateWork,
        sFunc(NActors::TEvents::TEvPoison, HandlePoison);
    )

    void HandlePoison() {
        PassAway();
    }

    void RunCallback() {
        auto outcome = co_await Callback();
        Send(ReplyTo, new TEvOutcome(std::move(outcome)));
        PassAway();
    }

    NActors::TActorId ReplyTo;
    TCallback Callback;
};

NGenerated::TDstSchemaChangerOutcome ExecuteWithMocks(
    TDstSchemaChangerInput input,
    NGenerated::TDstSchemaChangerContext& context)
{
    TMockAsyncTestRuntime runtime;
    const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
    runtime.Register(new TAsyncRunnerActor(
        replyEdge,
        [input = std::move(input), &context]() {
            return RunDstSchemaChanger(input, context);
        }));
    auto reply = runtime.GrabEdgeEvent<TEvOutcome>(replyEdge);
    return std::move(reply->Get()->Outcome);
}

NKikimrReplication::TSchemaChange MakeDesiredSchema(
    const TVector<std::pair<TString, TString>>& columns,
    ui64 version = 2)
{
    NKikimrReplication::TSchemaChange schema;
    schema.SetSourceSchemaVersion(version);
    schema.AddPrimaryKeyColumnNames("key");
    for (const auto& [name, type] : columns) {
        auto* column = schema.AddColumns();
        column->SetName(name);
        column->SetType(type);
    }
    return schema;
}

NKikimrScheme::TEvDescribeSchemeResult MakeTableDescription(
    const TVector<std::pair<TString, TString>>& columns,
    const TString& path = "/Root/replica1")
{
    NKikimrScheme::TEvDescribeSchemeResult result;
    result.SetStatus(NKikimrScheme::StatusSuccess);
    result.SetPath(path);
    auto* table = result.MutablePathDescription()->MutableTable();
    table->AddKeyColumnNames("key");
    for (const auto& [name, type] : columns) {
        auto* column = table->AddColumns();
        column->SetName(name);
        column->SetType(type);
    }
    return result;
}

NKikimrScheme::TEvModifySchemeTransactionResult MakeModifyResult(
    NKikimrScheme::EStatus status,
    ui64 txId,
    const TString& reason = {})
{
    NKikimrScheme::TEvModifySchemeTransactionResult result;
    result.SetStatus(status);
    result.SetTxId(txId);
    if (!reason.empty()) {
        result.SetReason(reason);
    }
    return result;
}

NKikimrScheme::TEvNotifyTxCompletionResult MakeCompletionResult(ui64 txId) {
    NKikimrScheme::TEvNotifyTxCompletionResult result;
    result.SetTxId(txId);
    return result;
}

TDstSchemaChangerInput MakeInput(
    const NKikimrReplication::TSchemaChange& desiredSchema,
    TSchemaChangeDstAlterSettings settings = {})
{
    return TDstSchemaChangerInput{
        .SchemeShardId = 72075186224037888ULL,
        .ReplicationId = 1,
        .TargetId = 1,
        .Kind = TReplication::ETargetKind::Table,
        .DstPathId = TPathId(72075186224037888ULL, 42),
        .DesiredSchema = desiredSchema,
        .Settings = std::move(settings),
    };
}

}

Y_UNIT_TEST_SUITE(DstSchemaChangerMockTest) {
    Y_UNIT_TEST(ShouldBuildAddAndDropColumnAlterPlanWithoutActors) {
        // given
        const auto current = MakeTableDescription({{"key", "Uint32"}, {"old_col", "Utf8"}});
        const auto desired = MakeDesiredSchema({{"key", "Uint32"}, {"new_col", "Int64"}});

        // when
        const auto plan = BuildSchemaAlterPlan(
            current.GetPathDescription().GetTable(),
            current.GetPath(),
            TPathId(1, 42),
            desired,
            {});

        // then
        UNIT_ASSERT_VALUES_EQUAL(plan.Status, NKikimrScheme::StatusSuccess);
        UNIT_ASSERT(plan.HasChanges);
        UNIT_ASSERT(plan.HasTableChanges);
        UNIT_ASSERT_VALUES_EQUAL(plan.Alter.GetAlterTable().ColumnsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(plan.Alter.GetAlterTable().GetColumns(0).GetName(), "new_col");
        UNIT_ASSERT_VALUES_EQUAL(plan.Alter.GetAlterTable().DropColumnsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(plan.Alter.GetAlterTable().GetDropColumns(0).GetName(), "old_col");
    }

    Y_UNIT_TEST(ShouldPersistAllocatedTxIdProposeAlterWaitCompletionAndReDescribe) {
        // given
        const auto desired = MakeDesiredSchema({{"key", "Uint32"}, {"value", "Utf8"}});
        NGenerated::TTxProxyClientMock txProxy;
        NGenerated::TSchemeShardClientMock schemeShard;
        NGenerated::TDstSchemaChangerParentMock parent;

        txProxy.PushAllocateTxIdResult(NGenerated::TAllocatedTxId{.TxId = 1001});
        parent.PushPersistTxIdResult(1001);
        schemeShard.PushDescribeSchemeResult(MakeTableDescription({{"key", "Uint32"}}));
        schemeShard.PushModifySchemeResult(MakeModifyResult(NKikimrScheme::StatusAccepted, 1001));
        schemeShard.PushNotifyTxCompletionResult(MakeCompletionResult(1001));
        schemeShard.PushDescribeSchemeResult(MakeTableDescription({{"key", "Uint32"}, {"value", "Utf8"}}));

        NGenerated::TDstSchemaChangerContext context{
            .TxProxy = txProxy,
            .SchemeShard = schemeShard,
            .Parent = parent,
            .Controls = {.RetryInterval = TDuration::MilliSeconds(1)},
        };

        // when
        const auto outcome = ExecuteWithMocks(MakeInput(desired), context);

        // then
        UNIT_ASSERT_VALUES_EQUAL(outcome.Status, NKikimrScheme::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(outcome.TxId, 1001u);
        UNIT_ASSERT_VALUES_EQUAL(txProxy.GetAllocateTxIdCallCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(parent.GetPersistedTxIds().size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(parent.GetPersistedTxIds()[0], 1001u);
        UNIT_ASSERT_VALUES_EQUAL(schemeShard.GetModifySchemeCalls().size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(schemeShard.GetNotifyTxCompletionCalls().size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(schemeShard.GetDescribeSchemeCallCount(), 2u);
    }

    Y_UNIT_TEST(ShouldReDescribeAndWaitCompletionAfterAlreadyExistsRace) {
        // given
        const auto desired = MakeDesiredSchema({{"key", "Uint32"}, {"value", "Utf8"}});
        NGenerated::TTxProxyClientMock txProxy;
        NGenerated::TSchemeShardClientMock schemeShard;
        NGenerated::TDstSchemaChangerParentMock parent;

        txProxy.PushAllocateTxIdResult(NGenerated::TAllocatedTxId{.TxId = 500});
        parent.PushPersistTxIdResult(500);
        schemeShard.PushDescribeSchemeResult(MakeTableDescription({{"key", "Uint32"}}));
        schemeShard.PushModifySchemeResult(MakeModifyResult(NKikimrScheme::StatusAlreadyExists, 500));
        schemeShard.PushDescribeSchemeResult(MakeTableDescription({{"key", "Uint32"}, {"value", "Utf8"}}));
        schemeShard.PushNotifyTxCompletionResult(MakeCompletionResult(500));
        schemeShard.PushDescribeSchemeResult(MakeTableDescription({{"key", "Uint32"}, {"value", "Utf8"}}));

        NGenerated::TDstSchemaChangerContext context{
            .TxProxy = txProxy,
            .SchemeShard = schemeShard,
            .Parent = parent,
            .Controls = {.RetryInterval = TDuration::MilliSeconds(1)},
        };

        // when
        const auto outcome = ExecuteWithMocks(MakeInput(desired), context);

        // then
        UNIT_ASSERT_VALUES_EQUAL(outcome.Status, NKikimrScheme::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(outcome.TxId, 500u);
        UNIT_ASSERT_VALUES_EQUAL(schemeShard.GetDescribeSchemeCallCount(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(schemeShard.GetNotifyTxCompletionCalls().size(), 1u);
    }

    Y_UNIT_TEST(ShouldRetryAfterDeliveryProblemDuringModifyScheme) {
        // given
        const auto desired = MakeDesiredSchema({{"key", "Uint32"}, {"value", "Utf8"}});
        NGenerated::TTxProxyClientMock txProxy;
        NGenerated::TSchemeShardClientMock schemeShard;
        NGenerated::TDstSchemaChangerParentMock parent;

        txProxy.PushAllocateTxIdResult(NGenerated::TAllocatedTxId{.TxId = 700});
        parent.PushPersistTxIdResult(700);
        schemeShard.PushDescribeSchemeResult(MakeTableDescription({{"key", "Uint32"}}));
        schemeShard.PushModifySchemeResult(NAsyncRpc::TDeliveryProblem{});

        txProxy.PushAllocateTxIdResult(NGenerated::TAllocatedTxId{.TxId = 701});
        schemeShard.PushDescribeSchemeResult(MakeTableDescription({{"key", "Uint32"}, {"value", "Utf8"}}));
        schemeShard.PushNotifyTxCompletionResult(MakeCompletionResult(700));
        schemeShard.PushDescribeSchemeResult(MakeTableDescription({{"key", "Uint32"}, {"value", "Utf8"}}));

        NGenerated::TDstSchemaChangerContext context{
            .TxProxy = txProxy,
            .SchemeShard = schemeShard,
            .Parent = parent,
            .Controls = {.RetryInterval = TDuration::MilliSeconds(1)},
        };

        // when
        const auto outcome = ExecuteWithMocks(MakeInput(desired), context);

        // then
        UNIT_ASSERT_VALUES_EQUAL(outcome.Status, NKikimrScheme::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(outcome.TxId, 700u);
        UNIT_ASSERT_VALUES_EQUAL(txProxy.GetAllocateTxIdCallCount(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(parent.GetPersistedTxIds().size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(schemeShard.GetNotifyTxCompletionCalls()[0], 700u);
    }

    Y_UNIT_TEST(ShouldStopBeforeTableChangeWithoutPersistingTxId) {
        // given
        const auto desired = MakeDesiredSchema({{"key", "Uint32"}, {"value", "Utf8"}});
        NGenerated::TTxProxyClientMock txProxy;
        NGenerated::TSchemeShardClientMock schemeShard;
        NGenerated::TDstSchemaChangerParentMock parent;

        txProxy.PushAllocateTxIdResult(NGenerated::TAllocatedTxId{.TxId = 800});
        schemeShard.PushDescribeSchemeResult(MakeTableDescription({{"key", "Uint32"}}));

        NGenerated::TDstSchemaChangerContext context{
            .TxProxy = txProxy,
            .SchemeShard = schemeShard,
            .Parent = parent,
            .Controls = {.RetryInterval = TDuration::MilliSeconds(1)},
        };

        // when
        const auto outcome = ExecuteWithMocks(
            MakeInput(desired, TSchemaChangeDstAlterSettings{.StopBeforeTableChange = true}),
            context);

        // then
        UNIT_ASSERT_VALUES_EQUAL(outcome.Status, NKikimrScheme::StatusSuccess);
        UNIT_ASSERT(outcome.StoppedBeforeTableChange);
        UNIT_ASSERT(parent.GetPersistedTxIds().empty());
        UNIT_ASSERT(schemeShard.GetModifySchemeCalls().empty());
    }

    Y_UNIT_TEST(ShouldFailWhenSchemaStillDiffersAfterCompletion) {
        // given
        const auto desired = MakeDesiredSchema({{"key", "Uint32"}, {"value", "Utf8"}});
        NGenerated::TTxProxyClientMock txProxy;
        NGenerated::TSchemeShardClientMock schemeShard;
        NGenerated::TDstSchemaChangerParentMock parent;

        txProxy.PushAllocateTxIdResult(NGenerated::TAllocatedTxId{.TxId = 900});
        parent.PushPersistTxIdResult(900);
        schemeShard.PushDescribeSchemeResult(MakeTableDescription({{"key", "Uint32"}}));
        schemeShard.PushModifySchemeResult(MakeModifyResult(NKikimrScheme::StatusAccepted, 900));
        schemeShard.PushNotifyTxCompletionResult(MakeCompletionResult(900));
        schemeShard.PushDescribeSchemeResult(MakeTableDescription({{"key", "Uint32"}}));

        NGenerated::TDstSchemaChangerContext context{
            .TxProxy = txProxy,
            .SchemeShard = schemeShard,
            .Parent = parent,
            .Controls = {.RetryInterval = TDuration::MilliSeconds(1)},
        };

        // when
        const auto outcome = ExecuteWithMocks(MakeInput(desired), context);

        // then
        UNIT_ASSERT_VALUES_EQUAL(outcome.Status, NKikimrScheme::StatusPreconditionFailed);
        UNIT_ASSERT_STRING_CONTAINS(outcome.Error, "destination schema differs after the DDL transaction completed");
    }

    Y_UNIT_TEST(ShouldEnrichPoolErrorWithDesiredFamilyMedia) {
        // given
        auto desired = MakeDesiredSchema({{"key", "Uint32"}, {"value", "Utf8"}});
        auto* defaultFamily = desired.AddFamilies();
        defaultFamily->SetName("default");
        defaultFamily->SetMedia("ssd");
        defaultFamily->SetCompression(NKikimrReplication::TSchemaChange::TFamily::COMPRESSION_OFF);
        defaultFamily->SetCacheMode(NKikimrReplication::TSchemaChange::TFamily::CACHE_MODE_REGULAR);
        for (ui32 idx = 0; idx < desired.ColumnsSize(); ++idx) {
            desired.MutableColumns(idx)->SetFamily("default");
        }

        NGenerated::TTxProxyClientMock txProxy;
        NGenerated::TSchemeShardClientMock schemeShard;
        NGenerated::TDstSchemaChangerParentMock parent;

        txProxy.PushAllocateTxIdResult(NGenerated::TAllocatedTxId{.TxId = 950});
        parent.PushPersistTxIdResult(950);
        schemeShard.PushDescribeSchemeResult(MakeTableDescription({{"key", "Uint32"}}));
        schemeShard.PushModifySchemeResult(MakeModifyResult(
            NKikimrScheme::StatusSchemeError,
            950,
            "unable determine pool kind"));

        NGenerated::TDstSchemaChangerContext context{
            .TxProxy = txProxy,
            .SchemeShard = schemeShard,
            .Parent = parent,
            .Controls = {.RetryInterval = TDuration::MilliSeconds(1)},
        };

        // when
        const auto outcome = ExecuteWithMocks(MakeInput(desired), context);

        // then
        UNIT_ASSERT_VALUES_EQUAL(outcome.Status, NKikimrScheme::StatusSchemeError);
        UNIT_ASSERT_STRING_CONTAINS(outcome.Error, "requires pool kind 'ssd'");
    }
}

}
