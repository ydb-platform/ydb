#include "schema_sync_ut_env.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/library/actors/core/executor_pool_base.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <ydb/core/protos/replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>

namespace NKikimr::NReplication::NController {

namespace {

const TString SrcTopic = "/Root/src/topic";
const TString DstTopic = "/Root/dst/topic";

// Makes the topic's entry in each round result look like a describe that exhausted its retries.
class TUndescribedTopicGate: public TDecorator {
public:
    explicit TUndescribedTopicGate(THolder<IActor> actor)
        : TDecorator(std::move(actor))
    {
    }

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext&) override {
        if (ev->GetTypeRewrite() == TEvPrivate::TEvSchemaRoundResult::EventType) {
            for (auto& object : ev->Get<TEvPrivate::TEvSchemaRoundResult>()->Objects) {
                if (object.SrcPath == SrcTopic) {
                    object.Issue.clear();
                    object.Undescribed = true;
                }
            }
        }
        return true;
    }
};

class TGateInstaller: public TActorRunnableItem::TImpl<TGateInstaller> {
public:
    explicit TGateInstaller(THolder<IActor> installer)
        : Installer(std::move(installer))
    {
    }

    void DoRun(IActor* controller) noexcept {
        const std::unique_ptr<TGateInstaller> self(this);
        if (controller) {
            TActivationContext::RegisterWithSameMailbox(Installer.Release(), controller->SelfId());
        }
    }

private:
    THolder<IActor> Installer;
};

// Wraps the controller actor on its own mailbox; real threads leave runtime observers blind to it.
void InstallUndescribedTopicGate(TSchemaSyncEnv& env) {
    auto& runtime = env.Destination.GetRuntime();
    const TActorId controller = ResolveTablet(runtime, env.ControllerId);
    const TActorId installed = runtime.AllocateEdgeActor();
    THolder<IActor> installer(new TFunctorActor([controller] {
        TMailbox& mailbox = TActivationContext::AsActorContext().Mailbox;
        THolder<IActor> gate(new TUndescribedTopicGate(THolder<IActor>(mailbox.DetachActor(controller.LocalId()))));
        DoActorInit(TActivationContext::ActorSystem(), gate.Get(), controller, {});
        mailbox.AttachActor(controller.LocalId(), gate.Release());
    }, installed));
    auto request = MakeHolder<TEvents::TEvResumeRunnable>(nullptr);
    request->Item = new TGateInstaller(std::move(installer));
    runtime.Send(IEventHandle::Create(controller, installed, request.Release(), TEvents::TEvResumeRunnable::EventFlags));
    UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(installed, TDuration::Seconds(30)), "gate not installed");
}

// Forwards everything to the pipe cache; while armed, answers a topic alter that clears MirrorFrom with an error.
// An armed attach rejects the next topic alter that sets MirrorFrom once.
class TDetachRejectGate: public TActor<TDetachRejectGate> {
public:
    TDetachRejectGate(const TActorId& pipeCache, std::shared_ptr<std::atomic<bool>> armed,
            std::shared_ptr<std::atomic<bool>> attachArmed)
        : TActor(&TThis::StateWork)
        , PipeCache(pipeCache)
        , Armed(std::move(armed))
        , AttachArmed(std::move(attachArmed))
    {
    }

    STATEFN(StateWork) {
        if (ev->GetTypeRewrite() == TEvPipeCache::EvForward) {
            namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
            auto* forward = ev->Get<TEvPipeCache::TEvForward>();
            if (forward->Ev && forward->Ev->Type() == TEvSchemeShard::EvModifySchemeTransaction) {
                const auto& record = static_cast<TEvSchemeShard::TEvModifySchemeTransaction*>(forward->Ev.Get())->Record;
                const bool attach = record.TransactionSize()
                    && record.GetTransaction(0).GetAlterPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom();
                if (record.TransactionSize()
                    && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup
                    && (attach ? AttachArmed->exchange(false) : Armed->load()))
                {
                    Send(ev->Sender, new TEvSchemeShard::TEvModifySchemeTransactionResult(
                        NKikimrScheme::StatusSchemeError, record.GetTxId(), forward->TabletId, "injected"));
                    return;
                }
            }
        }
        TActivationContext::Forward(ev, PipeCache);
    }

private:
    const TActorId PipeCache;
    std::shared_ptr<std::atomic<bool>> Armed;
    std::shared_ptr<std::atomic<bool>> AttachArmed;
};

class TTopicSyncEnv: public TSchemaSyncEnv {
public:
    explicit TTopicSyncEnv(const TVector<TString>& sourceSetup = {}, const TFeatureFlags& flags = TopicFlags(),
            const TString& sourceToken = "root@builtin", ui32 minVersionWalkIntervalSeconds = 0,
            const TString& srcRoot = "/Root/src", const TString& consumerName = {})
        : TSchemaSyncEnv(true, flags, sourceSetup, srcRoot, {}, "[::1]", sourceToken, minVersionWalkIntervalSeconds,
            1, NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_UNSPECIFIED, consumerName)
    {
    }

    bool DstExists(const TString& path) {
        return Destination.GetDescription(path).GetSchemeStatus() == NKikimrScheme::StatusSuccess;
    }

    std::optional<ui64> EndOffset(TEnv& env, const TString& path, ui32 partition = 0) {
        const auto desc = DescribeTopic(env, path);
        if (!desc || desc->GetPartitions().size() <= partition || !desc->GetPartitions()[partition].GetPartitionStats()) {
            return std::nullopt;
        }
        return desc->GetPartitions()[partition].GetPartitionStats()->GetEndOffset();
    }

    size_t PartitionCount(TEnv& env, const TString& path) {
        const auto desc = DescribeTopic(env, path);
        return desc ? desc->GetPartitions().size() : 0;
    }

    void SplitSourcePartition(const TString& path, ui32 partition) {
        AlterTopic(Source, path, NYdb::NTopic::TAlterTopicSettings()
            .BeginAlterPartitioningSettings()
                .MaxActivePartitions(4)
                .BeginAlterAutoPartitioningSettings()
                    .Strategy(NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp)
                .EndAlterAutoPartitioningSettings()
            .EndAlterTopicPartitioningSettings());
        const ui64 balancer = Source.GetDescription(path).GetPathDescription().GetPersQueueGroup().GetBalancerTabletID();
        Source.GetRuntime().SendToPipe(balancer, Source.GetSender(),
            new TEvPQ::TEvPartitionScaleStatusChanged(partition, NKikimrPQ::EScaleStatus::NEED_SPLIT));
        WaitFor([&] { return PartitionCount(Source, path) > 1; }, "source partition split");
    }

    void SetPartitions(const TString& path, ui64 count) {
        AlterTopic(Source, path, NYdb::NTopic::TAlterTopicSettings().AlterPartitioningSettings(count, count));
    }

    void MergeSourcePartitions() {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        const auto schemeShard = Source.GetSchemeshardId(SrcTopic);
        const auto txId = ++NextTxId;
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShard);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup);
        tx.SetWorkingDir("/Root/src");
        tx.SetInternal(true);
        auto& topic = *tx.MutableAlterPersQueueGroup();
        topic.SetName("topic");
        auto& merge = *topic.AddMerge();
        merge.SetPartition(0);
        merge.SetAdjacentPartition(1);
        const auto result = Source.Send<TEvSchemeShard::TEvModifySchemeTransactionResult>(schemeShard, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            result->Get()->Record.GetReason());
        Source.Send<TEvSchemeShard::TEvNotifyTxCompletionResult>(schemeShard, new TEvSchemeShard::TEvNotifyTxCompletion(txId));
    }

    TString ReplicationIssue() {
        const auto desc = Describe();
        if (!desc.GetState().HasError()) {
            return {};
        }
        TStringBuilder issues;
        for (const auto& issue : desc.GetState().GetError().GetIssues()) {
            issues << issue.message() << ";";
        }
        return issues;
    }

    bool HasTopicIssue(TStringBuf reason) {
        const auto desc = Describe();
        UNIT_ASSERT_C(desc.GetState().HasStandBy(), desc.ShortDebugString());
        for (const auto& target : desc.GetTargets()) {
            if (target.GetSrcPath() == SrcTopic) {
                for (const auto& issue : target.GetIssues()) {
                    if (TStringBuf(issue.message()).Contains(reason)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    TString StoredTopicIssue() {
        const auto rid = GetReplicationId();
        const auto rows = LocalQuery(Sprintf(R"((
            (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Issue) '()))))
        ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
        UNIT_ASSERT_VALUES_EQUAL(rows.ListSize(), 1);
        const auto& issue = rows.GetList(0).GetStruct(0);
        return issue.HasOptional() ? issue.GetOptional().GetText() : TString();
    }

    void RejectDetach(bool reject) {
        auto& runtime = Destination.GetRuntime();
        if (!DetachGate) {
            const auto pipeCache = runtime.GetLocalServiceId(MakePipePerNodeCacheID(false));
            DetachGate = runtime.Register(new TDetachRejectGate(pipeCache, DetachRejected, AttachRejected));
            runtime.RegisterService(MakePipePerNodeCacheID(false), DetachGate);
        }
        DetachRejected->store(reject);
    }

    void RejectNextAttach() {
        RejectDetach(false);
        AttachRejected->store(true);
    }

    void SetState(TStringBuf state) {
        Exec(Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = '" << state << "');");
    }

    std::shared_ptr<std::atomic<bool>> DetachRejected = std::make_shared<std::atomic<bool>>(false);
    std::shared_ptr<std::atomic<bool>> AttachRejected = std::make_shared<std::atomic<bool>>(false);
    TActorId DetachGate;

    TVector<TString> Consumers(const TString& path) {
        const auto desc = DescribeTopic(Source, path);
        UNIT_ASSERT_C(desc, "no source topic " << path);
        TVector<TString> names;
        for (const auto& consumer : desc->GetConsumers()) {
            names.emplace_back(consumer.GetConsumerName());
        }
        return names;
    }

    TString MirrorConsumer(const TString& path) {
        return Destination.GetDescription(path).GetPathDescription().GetPersQueueGroup()
            .GetPQTabletConfig().GetPartitionConfig().GetMirrorFrom().GetConsumer();
    }

    // Waits until the destination topic holds exactly the given messages.
    void WaitMirrored(const TVector<TString>& messages) {
        WaitFor([&] { return EndOffset(Destination, DstTopic) == ui64(messages.size()); },
            TStringBuilder() << messages.size() << " messages mirrored");
        UNIT_ASSERT_VALUES_EQUAL(ReadTopic(Destination, DstTopic, messages.size()), messages);
    }

    void WaitInitialRound() {
        WaitFor([&] { return Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
    }

    void CheckOneTopicTarget() {
        const auto desc = Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetTargets(0).GetDstPath(), DstTopic);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString());
        const auto consumers = Consumers(SrcTopic);
        UNIT_ASSERT_VALUES_EQUAL(consumers.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(consumers.front(), MirrorConsumer(DstTopic));
    }
};

}

Y_UNIT_TEST_SUITE(SchemaSyncTopics) {
    Y_UNIT_TEST(LateTopicJoinsAndMirrors) {
        TMirrorReaderFactory mirrorReader;
        TTopicSyncEnv env;
        env.SetMirrorReaderFactory(mirrorReader);
        env.WaitInitialRound();

        env.CreateTopic(env.Source, SrcTopic);
        env.WriteTopic(env.Source, SrcTopic, {"first", "second"});
        env.WaitMirrored({"first", "second"});
        env.CheckOneTopicTarget();

        // Messages written while the mirrorer is paused arrive once it resumes.
        mirrorReader.Pause();
        Y_DEFER { mirrorReader.Resume(); };
        env.WriteTopic(env.Source, SrcTopic, {"third"});
        Sleep(TDuration::Seconds(2));
        UNIT_ASSERT(env.EndOffset(env.Destination, DstTopic) == 2u);
        mirrorReader.Resume();
        env.WaitMirrored({"first", "second", "third"});
    }

    Y_UNIT_TEST(LateTopicWaitsForNamedConsumer) {
        TTopicSyncEnv env({}, TSchemaSyncEnv::TopicFlags(), "root@builtin", 0, "/Root/src", "reader");
        env.WaitInitialRound();
        env.Exec(env.Source, "CREATE TOPIC `/Root/src/topic` (CONSUMER reader);");
        env.CreateTopic(env.Source, "/Root/src/other");
        env.WriteTopic(env.Source, SrcTopic, {"before"});
        env.WriteTopic(env.Source, "/Root/src/other", {"other"});

        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetSchemaSync().ObjectsSize() == 1 && desc.GetSchemaSync().GetObjects(0).GetSrcPath() == SrcTopic
                && env.EndOffset(env.Destination, "/Root/dst/other") == 1u;
        }, "pending topic and other topic mirrored");
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
        const auto& object = desc.GetSchemaSync().GetObjects(0);
        UNIT_ASSERT_EQUAL(object.GetState(), NKikimrReplication::TSchemaSyncState::OBJECT_STATE_PENDING);
        UNIT_ASSERT_STRING_CONTAINS(object.GetIssue(), "CONSUMER 'reader' already exists");
        UNIT_ASSERT(!env.DstExists(DstTopic));
        UNIT_ASSERT_VALUES_EQUAL(env.Consumers(SrcTopic), (TVector<TString>{"reader"}));

        env.Exec(env.Source, "ALTER TOPIC `/Root/src/topic` DROP CONSUMER reader;");
        env.WaitMirrored({"before"});
        UNIT_ASSERT_VALUES_EQUAL(env.MirrorConsumer(DstTopic), "reader");
        const auto joined = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(joined.TargetsSize(), 2, joined.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(joined.GetSchemaSync().ObjectsSize(), 0, joined.ShortDebugString());
    }

    Y_UNIT_TEST(SourceDropDropsDestinationAndConsumer) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"});
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        env.CheckOneTopicTarget();

        env.DropTopic(env.Source, SrcTopic);
        env.WaitFor([&] { return !env.DstExists(DstTopic); }, "destination topic dropped");
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 0 && desc.GetSchemaSync().GetObjectCount() == 0;
        }, "target and catalog row erased");
        env.WaitRound();
        const auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasStandBy(), desc.ShortDebugString());
        UNIT_ASSERT(!env.DescribeTopic(env.Source, SrcTopic));
    }

    Y_UNIT_TEST(DropAndRecreateKeepsOnlyNewMessages) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"});
        env.WriteTopic(env.Source, SrcTopic, {"old-1", "old-2"});
        env.WaitMirrored({"old-1", "old-2"});
        const auto oldId = env.Destination.GetPathId(DstTopic);
        const auto oldConsumer = env.MirrorConsumer(DstTopic);

        env.DropTopic(env.Source, SrcTopic);
        env.CreateTopic(env.Source, SrcTopic);
        env.WriteTopic(env.Source, SrcTopic, {"new-1"});

        env.WaitFor([&] {
            return env.DstExists(DstTopic) && env.Destination.GetPathId(DstTopic) != oldId
                && !env.MirrorConsumer(DstTopic).empty();
        }, "new destination topic");
        env.WaitMirrored({"new-1"});
        UNIT_ASSERT_VALUES_UNEQUAL(env.MirrorConsumer(DstTopic), oldConsumer);
        env.WriteTopic(env.Source, SrcTopic, {"new-2"});
        env.WaitMirrored({"new-1", "new-2"});
        env.CheckOneTopicTarget();
    }

    // The replication account may alter the followed topic but not its replacement: cleanup of the old
    // consumer must not try the replacement, or the old destination is never dropped.
    Y_UNIT_TEST(ReplacementWithoutAlterRightsDoesNotBlockCleanup) {
        const TString user = "replicator@builtin";
        TTopicSyncEnv env({
            "CREATE TOPIC `/Root/src/topic`;",
            TStringBuilder() << "GRANT 'ydb.database.connect' ON `/Root` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.list' ON `/Root/src` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.full' ON `/Root/src/topic` TO `" << user << "`;",
        }, TSchemaSyncEnv::TopicFlags(), user);
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        const auto old = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(old.TargetsSize(), 1, old.ShortDebugString());
        const auto oldTarget = old.GetTargets(0).GetId();
        const auto oldId = env.Destination.GetPathId(DstTopic);

        env.DropTopic(env.Source, SrcTopic);
        env.CreateTopic(env.Source, SrcTopic);
        env.WaitFor([&] {
            const auto desc = env.Describe();
            const bool oldTargetLeft = AnyOf(desc.GetTargets(), [&](const auto& target) {
                return target.GetId() == oldTarget;
            });
            return !oldTargetLeft && (!env.DstExists(DstTopic) || env.Destination.GetPathId(DstTopic) != oldId);
        }, "old target and destination removed");
    }

    // Losing the directory grant does not stall a replication drop: the topic itself tells its identity.
    Y_UNIT_TEST(DropWithoutDirectoryAccessRemovesConsumer) {
        const TString user = "replicator@builtin";
        TTopicSyncEnv env({
            "CREATE TOPIC `/Root/src/topic`;",
            TStringBuilder() << "GRANT 'ydb.database.connect' ON `/Root` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.list' ON `/Root/src` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.full' ON `/Root/src/topic` TO `" << user << "`;",
        }, TSchemaSyncEnv::TopicFlags(), user);
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        UNIT_ASSERT_VALUES_EQUAL(env.Consumers(SrcTopic).size(), 1);
        env.Exec(env.Source, TStringBuilder() << "REVOKE 'ydb.generic.list' ON `/Root/src` FROM `" << user << "`;");

        auto& runtime = env.Destination.GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        auto drop = MakeHolder<TEvController::TEvDropReplication>();
        env.ReplicationPathId.ToProto(drop->Record.MutablePathId());
        ForwardToTablet(runtime, env.ControllerId, edge, drop.Release());
        auto result = runtime.GrabEdgeEvent<TEvController::TEvDropReplicationResult>(edge, TDuration::Seconds(60));
        UNIT_ASSERT_C(result, "Timed out waiting for the replication drop");
        UNIT_ASSERT_C(result->Get()->Record.GetStatus() == NKikimrReplication::TEvDropReplicationResult::SUCCESS,
            result->Get()->Record.ShortDebugString());
        UNIT_ASSERT(env.Consumers(SrcTopic).empty());
    }

    // DROP before a round sees a replacement: the account describes the new topic but cannot list its directory.
    Y_UNIT_TEST(DropAfterUnseenReplacementWithoutDirectoryAccess) {
        const TString user = "replicator@builtin";
        TTopicSyncEnv env({
            "CREATE TOPIC `/Root/src/topic`;",
            TStringBuilder() << "GRANT 'ydb.database.connect' ON `/Root` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.list' ON `/Root/src` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.full' ON `/Root/src/topic` TO `" << user << "`;",
        }, TSchemaSyncEnv::TopicFlags(), user);
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        // No round may notice the replacement before the drop.
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(3600);
        env.WaitRound();

        env.DropTopic(env.Source, SrcTopic);
        env.CreateTopic(env.Source, SrcTopic);
        env.Exec(env.Source, TStringBuilder() << "REVOKE 'ydb.generic.list' ON `/Root/src` FROM `" << user << "`;");
        env.Exec(env.Source, TStringBuilder() << "GRANT 'ydb.granular.describe_schema' ON `/Root/src/topic` TO `" << user << "`;");

        auto& runtime = env.Destination.GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        auto drop = MakeHolder<TEvController::TEvDropReplication>();
        env.ReplicationPathId.ToProto(drop->Record.MutablePathId());
        ForwardToTablet(runtime, env.ControllerId, edge, drop.Release());
        auto result = runtime.GrabEdgeEvent<TEvController::TEvDropReplicationResult>(edge, TDuration::Seconds(60));
        UNIT_ASSERT_C(result, "Timed out waiting for the replication drop");
        UNIT_ASSERT_C(result->Get()->Record.GetStatus() == NKikimrReplication::TEvDropReplicationResult::SUCCESS,
            result->Get()->Record.ShortDebugString());
    }

    Y_UNIT_TEST(RestartDuringJoinKeepsOneTarget) {
        TTopicSyncEnv env;
        env.WaitInitialRound();
        env.SetCreateStreamLimit(0);

        env.CreateTopic(env.Source, SrcTopic);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1; }, "joined target");
        env.RebootController();
        env.WaitRound();
        env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 1);
        UNIT_ASSERT(!env.DstExists(DstTopic));

        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        env.CheckOneTopicTarget();

        // A restart after the destination exists adopts it.
        env.RebootController();
        env.WaitRound();
        env.WriteTopic(env.Source, SrcTopic, {"b"});
        env.WaitMirrored({"a", "b"});
        env.CheckOneTopicTarget();
    }

    Y_UNIT_TEST(DoneBeforeJoinAddsNoTarget) {
        TTopicSyncEnv env;
        env.WaitInitialRound();
        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");

        env.CreateTopic(env.Source, SrcTopic);
        Sleep(TDuration::Seconds(4));
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 0);
        UNIT_ASSERT(!env.DstExists(DstTopic));
        UNIT_ASSERT(env.Consumers(SrcTopic).empty());
    }

    Y_UNIT_TEST(DescribeShowsTopicKind) {
        TTopicSyncEnv env;
        env.WaitInitialRound();
        env.CreateTopic(env.Destination, DstTopic);

        env.CreateTopic(env.Source, SrcTopic);
        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetSchemaSync().ObjectsSize() == 1
                && desc.GetSchemaSync().GetObjects(0).GetState() == NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED;
        }, "blocked topic object");
        const auto& object = desc.GetSchemaSync().GetObjects(0);
        UNIT_ASSERT_VALUES_EQUAL(object.GetSrcPath(), SrcTopic);
        UNIT_ASSERT_EQUAL_C(object.GetKind(), NKikimrReplication::TSchemaSyncState::OBJECT_KIND_TOPIC, desc.ShortDebugString());
        UNIT_ASSERT_STRING_CONTAINS(object.GetIssue(), "not created by this replication");
    }

    Y_UNIT_TEST(TableAndTopicBothActiveWithKnownLag) {
        TTopicSyncEnv env({
            "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key));",
            "CREATE TOPIC `/Root/src/topic`;",
        });
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t") == R"([[[1u];["a"]]])"; }, "table");
        env.WaitMirrored({"a"});

        const auto lagKnown = [&] {
            const auto desc = env.Describe();
            return desc.GetState().HasStandBy() && desc.GetState().GetStandBy().HasLagMilliSeconds();
        };
        env.WaitFor(lagKnown, "replication lag");
        auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString());

        // A topic joining later does not hide the lag either.
        env.CreateTopic(env.Source, "/Root/src/late");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 3; }, "late topic target");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (2u, "b"u);)");
        env.WaitFor(lagKnown, "replication lag after a late topic");

        env.RebootController();
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (3u, "c"u);)");
        env.WaitFor(lagKnown, "replication lag after a restart");
        desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 3, desc.ShortDebugString());
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
    }

    Y_UNIT_TEST(PartitionIncreaseIsFollowed) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"});
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});

        env.SetPartitions(SrcTopic, 3);
        env.WriteTopic(env.Source, SrcTopic, {"p1-a"}, 1);
        env.WriteTopic(env.Source, SrcTopic, {"p2-a"}, 2);
        env.WaitFor([&] { return env.PartitionCount(env.Destination, DstTopic) == 3; }, "destination partitions");
        env.WriteTopic(env.Source, SrcTopic, {"p1-b"}, 1);
        env.WaitFor([&] {
            return env.EndOffset(env.Destination, DstTopic, 1) == 2u && env.EndOffset(env.Destination, DstTopic, 2) == 1u;
        }, "new partitions mirrored");
        UNIT_ASSERT_VALUES_EQUAL(env.ReadTopic(env.Destination, DstTopic, 2, 1), (TVector<TString>{"p1-a", "p1-b"}));
        UNIT_ASSERT_VALUES_EQUAL(env.ReadTopic(env.Destination, DstTopic, 1, 2), (TVector<TString>{"p2-a"}));
        env.WriteTopic(env.Source, SrcTopic, {"b"});
        env.WaitMirrored({"a", "b"});
        env.CheckOneTopicTarget();
    }

    // A partition alter that fails for good fails only its topic: rounds go on and a new table still joins.
    Y_UNIT_TEST(FailedPartitionAlterFailsOnlyTheTopic) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"});
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});

        env.DropTopic(env.Destination, DstTopic);
        env.SetPartitions(SrcTopic, 2);
        const auto topicIssue = [&]() -> TString {
            const auto desc = env.Describe();
            for (const auto& target : desc.GetTargets()) {
                if (target.GetSrcPath() == SrcTopic && target.IssuesSize()) {
                    return target.GetIssues(0).message();
                }
            }
            return {};
        };
        env.WaitFor([&] { return topicIssue().Contains("Alter dst error"); }, "topic target error");
        UNIT_ASSERT_C(env.ReplicationIssue().empty(), env.ReplicationIssue());

        env.Exec(env.Source, "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t") == R"([[[1u];["a"]]])"; }, "new table");

        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());
        UNIT_ASSERT_STRING_CONTAINS(topicIssue(), "destination topic does not exist");
    }

    // A failed topic is not waited for: the version is recorded again and rounds skip the walk.
    Y_UNIT_TEST(FailedTopicDoesNotForceWalks) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"});
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});

        env.DropTopic(env.Destination, DstTopic);
        env.SetPartitions(SrcTopic, 2);
        env.WaitFor([&] { return env.TargetIssue(DstTopic).Contains("Alter dst error"); }, "topic target error");
        const auto version = env.Describe().GetSchemaSync().GetVersion();

        env.SetPartitions(SrcTopic, 3);
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetVersion() > version; }, "version recorded");
        TString walk;
        ui32 quiet = 0;
        env.WaitFor([&] {
            const auto current = env.WaitRound().GetSchemaSync().GetLastWalkTime().ShortDebugString();
            quiet = current == walk ? quiet + 1 : 0;
            walk = current;
            return quiet >= 3;
        }, "rounds without a walk");
        UNIT_ASSERT_STRING_CONTAINS(env.TargetIssue(DstTopic), "Alter dst error");
        UNIT_ASSERT_C(env.ReplicationIssue().empty(), env.ReplicationIssue());
    }

    // The detach of the last topic fails: its mirror still runs, so the replication must not read as paused.
    Y_UNIT_TEST(FailedPauseDetachIsNotPaused) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"});
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});

        env.RejectDetach(true);
        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'PAUSED');");
        env.WaitFor([&] { return env.TargetIssue(DstTopic).Contains("Alter dst error"); }, "detach rejected");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasPaused(), desc.ShortDebugString());
        UNIT_ASSERT_C(desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT(!env.MirrorConsumer(DstTopic).empty());
    }

    Y_UNIT_TEST(FailedPartitionAlterFailsReplicationUnderStrictPolicy) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"});
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncErrorPolicy(
            NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_REPLICATION);
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});

        env.DropTopic(env.Destination, DstTopic);
        env.SetPartitions(SrcTopic, 2);
        env.WaitFor([&] { return env.ReplicationIssue().Contains("Alter dst error"); }, "replication error");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasError(), desc.ShortDebugString());
    }

    static NTestHelpers::TFeatureFlags WithoutSplitReplay() {
        auto flags = TSchemaSyncEnv::TopicFlags();
        flags.FeatureFlags.SetEnableMirroredTopicSplitMerge(false);
        return flags;
    }

    Y_UNIT_TEST(SplitReportsTopicIssueAndKeepsFollowingTables) {
        TTopicSyncEnv env({
            "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key));",
            "CREATE TOPIC `/Root/src/topic`;",
        }, WithoutSplitReplay());
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "old"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t") == R"([[[1u];["old"]]])"; }, "initial table");
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        const auto dstId = env.Destination.GetPathId(DstTopic);

        env.SplitSourcePartition(SrcTopic, 0);
        env.WaitFor([&] { return env.HasTopicIssue("split replay is disabled"); }, "split issue");
        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (2u, "late"u);)");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "new"u);)");

        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/late") == R"([[[2u];["late"]]])"; }, "late table");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t") == R"([[[1u];["new"]]])"; }, "table update");
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 3, desc.ShortDebugString());
        UNIT_ASSERT(env.HasTopicIssue("split replay is disabled"));
        for (const auto& target : desc.GetTargets()) {
            if (target.GetSrcPath() != SrcTopic) {
                UNIT_ASSERT_VALUES_EQUAL_C(target.IssuesSize(), 0, desc.ShortDebugString());
            }
        }
        UNIT_ASSERT(env.DstExists(DstTopic));
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetPathId(DstTopic), dstId);
        UNIT_ASSERT_VALUES_EQUAL(env.ReadTopic(env.Destination, DstTopic, 1), (TVector<TString>{"a"}));
    }

    // A describe that fails for the round keeps the last confirmed issue.
    Y_UNIT_TEST(UndescribedTopicKeepsItsIssue) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"}, WithoutSplitReplay());
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        env.SplitSourcePartition(SrcTopic, 0);
        env.WaitFor([&] { return env.HasTopicIssue("split replay is disabled"); }, "split issue");

        InstallUndescribedTopicGate(env);
        // Only a walk describes the topic: a new table makes one.
        env.Exec(env.Source, "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 2; }, "table joined");
        env.WaitRound();
        UNIT_ASSERT(env.HasTopicIssue("split replay is disabled"));
    }

    // A retried alter clears its error before the next walk and keeps the confirmed split warning.
    Y_UNIT_TEST(RetriedAlterClearsItsErrorAndKeepsSplitIssue) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"}, WithoutSplitReplay());
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        env.SplitSourcePartition(SrcTopic, 0);
        env.WaitFor([&] { return env.HasTopicIssue("split replay is disabled"); }, "split issue");
        InstallUndescribedTopicGate(env); // no walk rewrites the topic issue

        env.SetState("PAUSED");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        env.RejectNextAttach();
        env.SetState("STANDBY");
        env.WaitFor([&] { return env.TargetIssue(DstTopic).Contains("Alter dst error"); }, "attach rejected");

        env.SetState("PAUSED");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused again");
        env.SetState("STANDBY");
        env.WaitFor([&] {
            return !env.MirrorConsumer(DstTopic).empty() && env.Describe().GetState().HasStandBy();
        }, "mirror attached by the retry");
        const auto issues = env.TargetIssue(DstTopic);
        UNIT_ASSERT_C(!issues.Contains("Alter dst error"), issues);
        UNIT_ASSERT_STRING_CONTAINS(issues, "split replay is disabled");
        UNIT_ASSERT_STRING_CONTAINS(env.StoredTopicIssue(), "split replay is disabled");
    }

    // A split during the mirror create waits for the create: failing it earlier would orphan the mirror.
    Y_UNIT_TEST(SplitDuringCreateWaitsForTheMirror) {
        TTopicSyncEnv env({}, WithoutSplitReplay());
        env.WaitInitialRound();
        env.HoldAllocateTxId(true);
        Y_DEFER { env.HoldAllocateTxId(false); };

        env.CreateTopic(env.Source, SrcTopic);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && *env.AllocateHeldCount > 0; }, "create held");
        env.SplitSourcePartition(SrcTopic, 0);
        env.WaitFor([&] { return env.HasTopicIssue("split replay is disabled"); }, "split issue during the create");
        UNIT_ASSERT_C(!env.ReplicationIssue().Contains("Source topic cannot be followed"), env.ReplicationIssue());

        env.HoldAllocateTxId(false);
        env.WaitFor([&] { return !env.MirrorConsumer(DstTopic).empty(); }, "mirror attached after the split");

        auto& runtime = env.Destination.GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        auto drop = MakeHolder<TEvController::TEvDropReplication>();
        env.ReplicationPathId.ToProto(drop->Record.MutablePathId());
        drop->Record.SetCascade(true);
        ForwardToTablet(runtime, env.ControllerId, edge, drop.Release());
        auto result = runtime.GrabEdgeEvent<TEvController::TEvDropReplicationResult>(edge, TDuration::Seconds(60));
        UNIT_ASSERT_C(result, "Timed out waiting for the replication drop");
        env.WaitFor([&] { return !env.DstExists(DstTopic); }, "mirror dropped with the replication");
    }

    // A split seen while the last PAUSE detach waits for a tx id must not cancel the detach.
    Y_UNIT_TEST(SplitDuringPauseDetachWaitsForTheDetach) {
        const TString srcTopic = "/Root/src/d/topic";
        TTopicSyncEnv env({}, WithoutSplitReplay(), "root@builtin", 0, "/Root/src/d");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().HasRoundIssue(); }, "failed first round");

        // The table stays undescribed: the first walk is partial and the rounds go on during PAUSE.
        auto& source = env.Source.GetRuntime();
        auto armed = std::make_shared<std::atomic<bool>>(true);
        source.RegisterService(MakeTxProxyID(), source.Register(
            new TDescribeGate(source.GetLocalServiceId(MakeTxProxyID()), "/Root/src/d/t2", armed)));
        env.Exec(env.Source, "CREATE TABLE `/Root/src/d/t2` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.CreateTopic(env.Source, srcTopic);
        env.WaitFor([&] { return !env.MirrorConsumer(DstTopic).empty(); }, "topic mirrored");
        UNIT_ASSERT(!env.Describe().GetSchemaSync().GetInitialRoundDone());

        const auto held = env.AllocateHeldCount->load();
        env.HoldAllocateTxId(true);
        Y_DEFER { env.HoldAllocateTxId(false); };
        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'PAUSED');");
        env.WaitFor([&] { return env.AllocateHeldCount->load() > held; }, "detach held");

        env.SplitSourcePartition(srcTopic, 0);
        env.WaitFor([&] { return env.TargetIssue(DstTopic).Contains("split replay is disabled"); }, "split issue");

        env.HoldAllocateTxId(false);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        env.WaitFor([&] { return env.MirrorConsumer(DstTopic).empty(); }, "mirror detached");
    }

    Y_UNIT_TEST(SplitFailsReplicationUnderStrictPolicy) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"}, WithoutSplitReplay());
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncErrorPolicy(
            NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_REPLICATION);
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        const auto dstId = env.Destination.GetPathId(DstTopic);

        env.SplitSourcePartition(SrcTopic, 0);
        env.WaitFor([&] { return env.ReplicationIssue().Contains("Source topic cannot be followed"); }, "replication error");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT(env.DstExists(DstTopic));
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetPathId(DstTopic), dstId);
    }

    static NTestHelpers::TFeatureFlags TopicSchemaReplicationFlags() {
        auto flags = TSchemaSyncEnv::TopicFlags();
        flags.FeatureFlags.SetEnableTopicSchemaReplication(true);
        return flags;
    }

    Y_UNIT_TEST(MergeReportsTopicIssueWithSplitReplayEnabled) {
        TTopicSyncEnv env({}, TopicSchemaReplicationFlags());
        env.CreateTopic(env.Source, SrcTopic, 3);
        env.AlterTopic(env.Source, SrcTopic, NYdb::NTopic::TAlterTopicSettings()
            .BeginAlterPartitioningSettings()
                .MaxActivePartitions(4)
                .BeginAlterAutoPartitioningSettings()
                    .Strategy(NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp)
                .EndAlterAutoPartitioningSettings()
            .EndAlterTopicPartitioningSettings());
        for (ui32 partition = 0; partition < 3; ++partition) {
            env.WriteTopic(env.Source, SrcTopic, {"before"}, partition);
            env.WaitFor([&] { return env.EndOffset(env.Destination, DstTopic, partition) == 1u; }, "mirrored partition");
        }
        const auto dstId = env.Destination.GetPathId(DstTopic);

        env.MergeSourcePartitions();
        env.WriteTopic(env.Source, SrcTopic, {"p12_m1", "p12_m2"}, 3);
        env.WaitFor([&] { return env.EndOffset(env.Source, SrcTopic, 3) == 2u; }, "merged partition");

        env.WaitFor([&] { return env.HasTopicIssue("partition merges"); }, "merge issue");
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetPathId(DstTopic), dstId);
        UNIT_ASSERT_VALUES_EQUAL(env.ReadTopic(env.Destination, DstTopic, 1, 2), (TVector<TString>{"before"}));
    }

    Y_UNIT_TEST(MergeFailsReplicationUnderStrictPolicy) {
        TTopicSyncEnv env({}, TopicSchemaReplicationFlags());
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncErrorPolicy(
            NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_REPLICATION);
        env.CreateTopic(env.Source, SrcTopic, 3);
        env.AlterTopic(env.Source, SrcTopic, NYdb::NTopic::TAlterTopicSettings()
            .BeginAlterPartitioningSettings()
                .MaxActivePartitions(4)
                .BeginAlterAutoPartitioningSettings()
                    .Strategy(NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp)
                .EndAlterAutoPartitioningSettings()
            .EndAlterTopicPartitioningSettings());
        for (ui32 partition = 0; partition < 3; ++partition) {
            env.WriteTopic(env.Source, SrcTopic, {"before"}, partition);
            env.WaitFor([&] { return env.EndOffset(env.Destination, DstTopic, partition) == 1u; }, "mirrored partition");
        }
        const auto dstId = env.Destination.GetPathId(DstTopic);

        env.MergeSourcePartitions();
        env.WaitFor([&] { return env.ReplicationIssue().Contains("partition merges"); }, "replication error");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetPathId(DstTopic), dstId);
    }

    Y_UNIT_TEST(TopicSchemaReplicationOwnsPartitionIncrease) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"}, TopicSchemaReplicationFlags());
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});

        env.SetPartitions(SrcTopic, 3);
        env.WriteTopic(env.Source, SrcTopic, {"p2-a"}, 2);
        env.WaitFor([&] { return env.PartitionCount(env.Destination, DstTopic) == 3; }, "destination partitions");
        env.WaitFor([&] { return env.EndOffset(env.Destination, DstTopic, 2) == 1u; }, "new partition mirrored");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        env.CheckOneTopicTarget();
    }

    Y_UNIT_TEST(TopicSchemaReplicationKeepsSplitTopicFollowed) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"}, TopicSchemaReplicationFlags());
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});

        const auto dstId = env.Destination.GetPathId(DstTopic);

        env.SplitSourcePartition(SrcTopic, 0);
        env.WaitRound();
        env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetPathId(DstTopic), dstId);
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        env.CheckOneTopicTarget();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetTargets(0).IssuesSize(), 0, desc.ShortDebugString());

        // PQ replays the split: a message written to a child reaches the destination.
        env.WriteTopic(env.Source, SrcTopic, {"child"}, 1);
        env.WaitFor([&] { return env.EndOffset(env.Destination, DstTopic, 1) == 1u; }, "child partition mirrored");
    }

    Y_UNIT_TEST(TopicSchemaReplicationWithoutSplitReplayReportsTopicIssue) {
        auto flags = TopicSchemaReplicationFlags();
        flags.FeatureFlags.SetEnableMirroredTopicSplitMerge(false);
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"}, flags);
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});

        env.SplitSourcePartition(SrcTopic, 0);
        env.WaitFor([&] { return env.HasTopicIssue("split replay is disabled"); }, "split issue");
        env.RebootController();
        UNIT_ASSERT(env.HasTopicIssue("split replay is disabled"));
        UNIT_ASSERT_STRING_CONTAINS(env.StoredTopicIssue(), "split replay is disabled");
    }

    Y_UNIT_TEST(RestartDuringPartitionAlterConverges) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"});
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});

        env.HoldAllocateTxId(true);
        env.SetPartitions(SrcTopic, 2);
        env.WaitFor([&] { return env.AllocateHeldCount->load() >= 1; }, "partition alter started");
        env.RebootController();
        env.WaitFor([&] { return env.AllocateHeldCount->load() >= 2; }, "partition alter restarted");
        UNIT_ASSERT_VALUES_EQUAL(env.PartitionCount(env.Destination, DstTopic), 1);
        env.HoldAllocateTxId(false);

        env.WriteTopic(env.Source, SrcTopic, {"p1"}, 1);
        env.WaitFor([&] { return env.EndOffset(env.Destination, DstTopic, 1) == 1u; }, "new partition mirrored");
        env.WaitRound();
        env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(env.PartitionCount(env.Destination, DstTopic), 2);
        UNIT_ASSERT_VALUES_EQUAL(env.ReadTopic(env.Destination, DstTopic, 1, 1), (TVector<TString>{"p1"}));
        env.WriteTopic(env.Source, SrcTopic, {"b"});
        env.WaitMirrored({"a", "b"});
        env.CheckOneTopicTarget();
    }

    // A partition increase seen while the destination is busy is followed once it is ready, not after the walk throttle.
    Y_UNIT_TEST(PendingPartitionIncreaseIsNotThrottled) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"}, TSchemaSyncEnv::TopicFlags(), "root@builtin", 3600);
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});

        // Restarts force the walks that the throttle would hold back.
        env.HoldAllocateTxId(true);
        env.SetPartitions(SrcTopic, 2);
        env.RebootController();
        env.WaitFor([&] { return env.AllocateHeldCount->load() >= 1; }, "partition alter started");
        env.SetPartitions(SrcTopic, 3);
        const auto held = env.AllocateHeldCount->load();
        env.RebootController();
        env.WaitFor([&] { return env.AllocateHeldCount->load() > held; }, "partition alter restarted");
        env.WaitRound();
        env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(env.PartitionCount(env.Destination, DstTopic), 1);

        env.HoldAllocateTxId(false);
        env.WaitFor([&] { return env.PartitionCount(env.Destination, DstTopic) == 3; }, "destination partitions",
            TDuration::Seconds(30));
        env.CheckOneTopicTarget();
    }

    Y_UNIT_TEST(DoneRequestedNoPartitionAlter) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"});
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");

        env.SetPartitions(SrcTopic, 2);
        Sleep(TDuration::Seconds(4));
        UNIT_ASSERT_VALUES_EQUAL(env.PartitionCount(env.Destination, DstTopic), 1);
        UNIT_ASSERT(env.MirrorConsumer(DstTopic).empty());
    }

    Y_UNIT_TEST(PausedFollowsPartitionsAfterResume) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"});
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        const auto setState = [&](TStringBuf state) {
            env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
                << "` SET (STATE = '" << state << "');");
        };
        setState("PAUSED");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");

        env.SetPartitions(SrcTopic, 2);
        Sleep(TDuration::Seconds(4));
        UNIT_ASSERT_VALUES_EQUAL(env.PartitionCount(env.Destination, DstTopic), 1);

        setState("STANDBY");
        env.WaitFor([&] { return env.PartitionCount(env.Destination, DstTopic) == 2; }, "destination partitions");
        env.WriteTopic(env.Source, SrcTopic, {"p1"}, 1);
        env.WaitFor([&] { return env.EndOffset(env.Destination, DstTopic, 1) == 1u; }, "new partition mirrored");
        env.CheckOneTopicTarget();
    }

    Y_UNIT_TEST(TopicNotReplicatedWithoutFollowTopics) {
        TTopicSyncEnv env({}, TSchemaSyncEnv::DefaultFlags());
        env.WaitInitialRound();
        env.CreateTopic(env.Source, SrcTopic);

        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            for (const auto& entry : desc.GetSchemaSync().GetNotReplicatedObjects()) {
                if (entry.GetSrcPath().EndsWith("/topic")) {
                    return true;
                }
            }
            return false;
        }, "topic listed as not replicated");
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 0);
        UNIT_ASSERT(!env.DstExists(DstTopic));
        UNIT_ASSERT(env.Consumers(SrcTopic).empty());
    }

    // The list is not persisted: the first round after a boot walks to rebuild it, whatever the version says.
    Y_UNIT_TEST(TopicNotReplicatedSurvivesReboot) {
        TTopicSyncEnv env({}, TSchemaSyncEnv::DefaultFlags());
        env.WaitInitialRound();
        env.CreateTopic(env.Source, SrcTopic);
        const auto isListed = [](const NKikimrReplication::TEvDescribeReplicationResult& desc) {
            return AnyOf(desc.GetSchemaSync().GetNotReplicatedObjects(), [](const auto& entry) { return entry.GetSrcPath().EndsWith("/topic"); });
        };
        env.WaitFor([&] { return isListed(env.Describe()); }, "topic listed as not replicated");

        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncWalkIntervalSeconds(600);
        env.WaitRound();
        env.RebootController();
        for (int i = 0; i < 2; ++i) {
            const auto desc = env.WaitRound();
            UNIT_ASSERT_C(isListed(desc), desc.ShortDebugString());
        }
    }

    Y_UNIT_TEST(SplitTopicBeforeFirstScan) {
        TTopicSyncEnv env;
        env.WaitInitialRound();
        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'PAUSED');");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        env.CreateTopic(env.Source, SrcTopic);
        env.SplitSourcePartition(SrcTopic, 0);
        env.WriteTopic(env.Source, SrcTopic, {"child"}, 1);
        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'STANDBY');");

        env.WaitFor([&] { return env.EndOffset(env.Destination, DstTopic, 1) == 1u; }, "child partition mirrored");
        const auto check = [&] {
            env.CheckOneTopicTarget();
            const auto description = env.DescribeTopic(env.Destination, DstTopic);
            UNIT_ASSERT(description);
            const auto& partitions = description->GetPartitions();
            UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 3);
            for (const auto& partition : partitions) {
                const auto parents = partition.GetParentPartitionIds();
                if (partition.GetPartitionId() == 0) {
                    UNIT_ASSERT(parents.empty());
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(parents.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(parents.front(), 0);
                }
            }
        };
        check();
        env.RebootController();
        env.WaitRound();
        check();
    }
}

}
