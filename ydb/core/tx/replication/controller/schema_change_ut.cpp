#include "controller.h"
#include "controller_impl.h"
#include "dst_alterer.h"
#include "dst_creator.h"
#include "dst_schema_changer.h"
#include "stream_creator.h"
#include "stream_remover.h"
#include "target_table.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ut_helpers/mock_service.h>
#include <ydb/core/tx/replication/ut_helpers/test_replication.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/executor_pool_base.h>
#include <ydb/library/actors/core/mon.h>
#include <ydb/library/mkql_proto/protos/minikql.pb.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/datetime/base.h>
#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/string/printf.h>

#include <atomic>
#include <functional>
#include <memory>

namespace NKikimr::NReplication::NController {

using namespace NTestHelpers;

namespace {

using TFamily = NKikimrReplication::TSchemaChange::TFamily;

NKikimrReplication::TSchemaChange MakeSchemaChange(
        ui64 step = 100, ui64 txId = 10, ui64 sourceSchemaVersion = 2,
        bool withExtraColumn = true)
{
    NKikimrReplication::TSchemaChange schema;
    schema.MutableVersion()->SetStep(step);
    schema.MutableVersion()->SetTxId(txId);
    schema.SetSourceSchemaVersion(sourceSchemaVersion);

    auto* key = schema.AddColumns();
    key->SetName("key");
    key->SetType("Uint32");

    auto* value = schema.AddColumns();
    value->SetName("value");
    value->SetType("Utf8");

    if (withExtraColumn) {
        auto* extra = schema.AddColumns();
        extra->SetName("extra");
        extra->SetType("Uint64");
    }

    schema.AddPrimaryKeyColumnNames("key");
    return schema;
}

NTestHelpers::TFeatureFlags MakeIndexReplicationFlags() {
    NTestHelpers::TFeatureFlags flags;
    flags.SetEnableChangefeedsOnIndexTables(true);
    flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
    flags.FeatureFlags.SetEnableAsyncReplicationRowSyncIndex(true);
    return flags;
}

NKikimrReplication::TSchemaChange MakeSyncIndexSchemaChange() {
    auto schema = MakeSchemaChange(100, 10, 2, false);
    auto& index = *schema.MutableIndexes()->AddItems();
    index.SetName("by_value");
    index.SetType("GlobalSync");
    index.AddIndexColumns("value");
    return schema;
}

NKikimrReplication::TSchemaChange MakeVectorIndexSchemaChange() {
    auto schema = MakeSchemaChange(100, 10, 2, false);
    auto& index = *schema.MutableIndexes()->AddItems();
    index.SetName("by_vector");
    index.SetType("GlobalVectorKmeansTree");
    index.AddIndexColumns("value");
    return schema;
}

void AddSyncIndex(NYdb::NTable::TSession& session, const TString& table, const TString& index) {
    const auto result = session.ExecuteSchemeQuery(TStringBuilder()
        << "ALTER TABLE `" << table << "` ADD INDEX " << index << " GLOBAL SYNC ON (value);").GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

NKikimrReplication::TSchemaChange MakeFamilySchemaChange(const TString& media) {
    auto schema = MakeSchemaChange(100, 10, 2, false);
    schema.MutableColumns(0)->SetFamily("default");
    schema.MutableColumns(1)->SetFamily("archive");

    auto* defaultFamily = schema.AddFamilies();
    defaultFamily->SetName("default");
    defaultFamily->SetCompression(TFamily::COMPRESSION_OFF);
    defaultFamily->SetCacheMode(TFamily::CACHE_MODE_REGULAR);

    auto* archive = schema.AddFamilies();
    archive->SetName("archive");
    archive->SetMedia(media);
    archive->SetCompression(TFamily::COMPRESSION_LZ4);
    archive->SetCacheMode(TFamily::CACHE_MODE_REGULAR);
    return schema;
}

// TTestEnv uses real actor threads, so runtime observers cannot reliably
// intercept actor-to-actor events. TBlockEvents is observer-based as well;
// the synchronization gates below therefore participate in actor routing.
class TDescribePathRequestGate: public TActorBootstrapped<TDescribePathRequestGate> {
    static constexpr ui64 RequestBlocked = 1;
    static constexpr ui64 ReleaseRequest = 2;

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& ev) {
        for (const auto& entry : ev->Get()->Request->ResultSet) {
            if (CanonizePath(JoinPath(entry.Path)) == Path) {
                PendingRequests.push_back(std::move(ev));
                Send(Notify, NActors::NewEvent<TEvents::TEvWakeup>(RequestBlocked));
                return;
            }
        }

        Send(ev->Forward(SchemeCache));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Tag, ReleaseRequest);
        UNIT_ASSERT(!PendingRequests.empty());
        for (auto& request : PendingRequests) {
            Send(request->Forward(SchemeCache));
        }
        PendingRequests.clear();
    }

public:
    TDescribePathRequestGate(const TActorId& schemeCache, const TActorId& notify, TString path)
        : SchemeCache(schemeCache)
        , Notify(notify)
        , Path(CanonizePath(path))
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySet, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
            default:
                Send(ev->Forward(SchemeCache));
        }
    }

    static ui64 RequestBlockedTag() {
        return RequestBlocked;
    }

    static ui64 ReleaseRequestTag() {
        return ReleaseRequest;
    }

private:
    const TActorId SchemeCache;
    const TActorId Notify;
    const TString Path;
    TVector<TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr> PendingRequests;
};

class TSchemaDescribeGate: public TActorBootstrapped<TSchemaDescribeGate> {
public:
    TSchemaDescribeGate(const TActorId& pipeCache, const TActorId& notify, TPathId pathId)
        : PipeCache(pipeCache)
        , Notify(notify)
        , PathId(pathId)
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
    }

    static constexpr ui64 Blocked = 20;
    static constexpr ui64 Release = 21;

private:
    void Handle(TEvPipeCache::TEvForward::TPtr& ev) {
        if (ev->Get()->Ev->Type() == NSchemeShard::TEvSchemeShard::TEvDescribeScheme::EventType) {
            const auto& record = static_cast<NSchemeShard::TEvSchemeShard::TEvDescribeScheme*>(ev->Get()->Ev.Get())->Record;
            if (record.GetSchemeshardId() == PathId.OwnerId && record.GetPathId() == PathId.LocalPathId) {
                Pending.push_back(std::move(ev));
                Send(Notify, NActors::NewEvent<TEvents::TEvWakeup>(Blocked));
                return;
            }
        }

        Send(ev->Forward(PipeCache));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Tag, Release);
        UNIT_ASSERT(!Pending.empty());
        for (auto& request : Pending) {
            Send(request->Forward(PipeCache));
        }
        Pending.clear();
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvForward, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            Send(ev->Forward(PipeCache));
        }
    }

    const TActorId PipeCache;
    const TActorId Notify;
    const TPathId PathId;
    TVector<TEvPipeCache::TEvForward::TPtr> Pending;
};

class TIndexRemovalGate: public TActorBootstrapped<TIndexRemovalGate> {
public:
    TIndexRemovalGate(const TActorId& pipeCache, const TActorId& notify)
        : PipeCache(pipeCache)
        , Notify(notify)
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
    }

private:
    void Handle(TEvPipeCache::TEvForward::TPtr& ev) {
        if (ev->Get()->Ev->Type() == NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType) {
            const auto& record = static_cast<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction*>(ev->Get()->Ev.Get())->Record;
            const bool removesIndex = AnyOf(record.GetTransaction(), [](const auto& tx) {
                return tx.HasDropIndex() || tx.HasCancelIndexBuild();
            });
            if (removesIndex) {
                Send(IEventHandle::New(Notify, ev->Sender, NActors::NewEvent<TEvents::TEvWakeup>(record.GetTxId())));
                Pending.emplace(record.GetTxId(), std::move(ev));
                return;
            }
        }

        Send(ev->Forward(PipeCache));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        const auto held = Pending.find(ev->Get()->Tag);
        UNIT_ASSERT(held != Pending.end());
        Send(held->second->Forward(PipeCache));
        Pending.erase(held);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvForward, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            Send(ev->Forward(PipeCache));
        }
    }

    const TActorId PipeCache;
    const TActorId Notify;
    THashMap<ui64, TEvPipeCache::TEvForward::TPtr> Pending;
};

template <bool CreateStream, bool DropStream = false>
class TProposalRecorder: public TActorBootstrapped<TProposalRecorder<CreateStream, DropStream>> {
    using TBase = TActorBootstrapped<TProposalRecorder<CreateStream, DropStream>>;

public:
    TProposalRecorder(const TActorId& proxy, const TActorId& notify)
        : Proxy(proxy)
        , Notify(notify)
    {
    }

    void Bootstrap() {
        TBase::Become(&TProposalRecorder::StateWork);
        TBase::Send(Notify, NActors::NewEvent<TEvents::TEvWakeup>());
    }

    STFUNC(StateWork) {
        if (ev->GetTypeRewrite() != TEvTxUserProxy::TEvProposeTransaction::EventType) {
            TBase::Send(ev->Forward(Proxy));
            return;
        }

        const auto& tx = ev->Get<TEvTxUserProxy::TEvProposeTransaction>()->Record.GetTransaction();
        const bool record = CreateStream ? tx.GetModifyScheme().HasCreateCdcStream()
            : DropStream ? tx.GetModifyScheme().HasDropCdcStream() : tx.HasCommitWrites();
        TBase::Send(ev->Forward(record ? Notify : Proxy));
    }

private:
    const TActorId Proxy;
    const TActorId Notify;
};

using TCommitWritesRecorder = TProposalRecorder<false>;
using TCreateCdcStreamRequestGate = TProposalRecorder<true>;
using TDropCdcStreamRequestGate = TProposalRecorder<false, true>;

class TWorkerRemovalGate: public TDecorator {
public:
    static constexpr ui64 Blocked = 22;
    static constexpr ui64 Release = 23;

    TWorkerRemovalGate(THolder<IActor> actor, TWorkerId worker, TActorId notify)
        : TDecorator(std::move(actor))
        , Worker(worker)
        , Notify(notify)
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
        const bool removingWorker = Blocking && ev->GetTypeRewrite() == TEvPrivate::TEvRemoveWorker::EventType;
        if (removingWorker && ev->Get<TEvPrivate::TEvRemoveWorker>()->Id == Worker) {
            Pending.push_back(std::move(ev));
            ctx.Send(Notify, NActors::NewEvent<TEvents::TEvWakeup>(Blocked));
            return false;
        }

        if (ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType && ev->Get<TEvents::TEvWakeup>()->Tag == Release) {
            Blocking = false;
            for (auto& pending : Pending) {
                ctx.Send(pending.Release());
            }
            Pending.clear();
            return false;
        }

        return true;
    }

private:
    const TWorkerId Worker;
    const TActorId Notify;
    bool Blocking = true;
    TVector<TAutoPtr<IEventHandle>> Pending;
};

class TRunWorkerBlocker: public TDecorator {
public:
    TRunWorkerBlocker(THolder<IActor> actor, THashSet<TWorkerId> workers)
        : TDecorator(std::move(actor))
        , Workers(std::move(workers))
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext&) override {
        return ev->GetTypeRewrite() != TEvService::TEvRunWorker::EventType
            || !Workers.contains(TWorkerId::Parse(ev->Get<TEvService::TEvRunWorker>()->Record.GetWorker()));
    }

private:
    const THashSet<TWorkerId> Workers;
};

template <typename TTargetEvent>
ui64 GetEventTargetId(const TTargetEvent& ev) {
    return ev.TargetId;
}

ui64 GetEventTargetId(const TEvService::TEvRunWorker& ev) {
    return TWorkerId::Parse(ev.Record.GetWorker()).TargetId();
}

template <typename TTargetEvent, ui64 FirstTag = 32>
class TTargetEventGate: public TDecorator {
public:
    static constexpr ui64 Blocked = FirstTag;
    static constexpr ui64 Release = FirstTag + 1;
    static constexpr ui64 Released = FirstTag + 2;

    TTargetEventGate(THolder<IActor> actor, ui64 targetId, TActorId notify)
        : TDecorator(std::move(actor))
        , TargetId(targetId)
        , Notify(notify)
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
        if (Blocking && ev->GetTypeRewrite() == TTargetEvent::EventType
            && GetEventTargetId(*ev->Get<TTargetEvent>()) == TargetId)
        {
            // Retain the registrar's original event, including its sender.
            Pending.push_back(std::move(ev));
            ctx.Send(Notify, NActors::NewEvent<TEvents::TEvWakeup>(Blocked), 0, TargetId);
            return false;
        }

        if (ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType) {
            switch (ev->Get<TEvents::TEvWakeup>()->Tag) {
            case Release:
                UNIT_ASSERT(!Pending.empty());
                Blocking = false;
                for (auto& pending : Pending) {
                    ctx.Send(pending.Release());
                }
                Pending.clear();
                ctx.Send(ctx.SelfID, NActors::NewEvent<TEvents::TEvWakeup>(Released));
                return false;
            case Released:
                ctx.Send(Notify, NActors::NewEvent<TEvents::TEvWakeup>(Released));
                return false;
            }
        }
        return true;
    }

private:
    const ui64 TargetId;
    const TActorId Notify;
    bool Blocking = true;
    TVector<TAutoPtr<IEventHandle>> Pending;
};

// Holds index-build progress, so an index stays write-only until released.
class TIndexBuildProgressGate: public TDecorator {
public:
    static constexpr ui64 Release = 35;

    explicit TIndexBuildProgressGate(THolder<IActor> actor)
        : TDecorator(std::move(actor))
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
        if (Blocking && ev->GetTypeRewrite() == TEvService::TEvIndexBuildProgress::EventType) {
            Pending.push_back(std::move(ev));
            return false;
        }
        if (ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType && ev->Get<TEvents::TEvWakeup>()->Tag == Release) {
            Blocking = false;
            for (auto& pending : Pending) {
                ctx.Send(pending.Release());
            }
            Pending.clear();
            return false;
        }
        return true;
    }

private:
    bool Blocking = true;
    TVector<TAutoPtr<IEventHandle>> Pending;
};

using TCompleteWorkerSetGate = TTargetEventGate<TEvPrivate::TEvCompleteWorkerSet>;
using TDropDstResultGate = TTargetEventGate<TEvPrivate::TEvDropDstResult>;
using TRunWorkerGate = TTargetEventGate<TEvService::TEvRunWorker, TCompleteWorkerSetGate::Released + 1>;

class TDstAlterResultGate: public TDecorator {
public:
    static constexpr ui64 Blocked = 24;
    static constexpr ui64 Release = 25;

    TDstAlterResultGate(THolder<IActor> actor, TActorId notify)
        : TDecorator(std::move(actor))
        , Notify(notify)
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
        if (Blocking && ev->GetTypeRewrite() == TEvPrivate::TEvAlterDstResult::EventType) {
            Pending.push_back(std::move(ev));
            ctx.Send(IEventHandle::New(Notify, Pending.back()->Sender, NActors::NewEvent<TEvents::TEvWakeup>(Blocked)));
            return false;
        }
        if (ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType && ev->Get<TEvents::TEvWakeup>()->Tag == Release) {
            Blocking = false;
            for (auto& pending : Pending) {
                ctx.Send(pending.Release());
            }
            Pending.clear();
            return false;
        }
        return true;
    }

private:
    const TActorId Notify;
    bool Blocking = true;
    TVector<TAutoPtr<IEventHandle>> Pending;
};

class TDeferredAlterResumeGate: public TDecorator {
public:
    static constexpr ui64 Release = 35;

    explicit TDeferredAlterResumeGate(THolder<IActor> actor)
        : TDecorator(std::move(actor))
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
        if (Blocking && ev->GetTypeRewrite() == TEvPrivate::TEvResumeDeferredAlter::EventType) {
            Pending.push_back(std::move(ev));
            return false;
        }

        if (ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType && ev->Get<TEvents::TEvWakeup>()->Tag == Release) {
            Blocking = false;
            for (auto& pending : Pending) {
                ctx.Send(pending.Release());
            }
            Pending.clear();
            return false;
        }

        return true;
    }

private:
    bool Blocking = true;
    TVector<TAutoPtr<IEventHandle>> Pending;
};

class TRegisterGateInstaller : public TActorRunnableItem::TImpl<TRegisterGateInstaller> {
public:
    explicit TRegisterGateInstaller(THolder<IActor> installer)
        : Installer(std::move(installer))
    {}

    void DoRun(IActor* controller) noexcept {
        // The event invokes the runnable with nullptr if it is discarded.
        const std::unique_ptr<TRegisterGateInstaller> self(this);
        if (controller) {
            TActivationContext::RegisterWithSameMailbox(Installer.Release(), controller->SelfId());
        }
    }

private:
    THolder<IActor> Installer;
};

template <typename TMakeGate>
TActorId InstallActorGate(TTestEnv& env, const TActorId& controller, TMakeGate makeGate) {
    TTestActorRuntime& runtime = env.GetRuntime();
    const TActorId installed = runtime.AllocateEdgeActor();
    THolder<IActor> installer(new TFunctorActor([controller, makeGate, notify = env.GetSender()] {
        const TActorContext& ctx = TActivationContext::AsActorContext();
        TMailbox& mailbox = ctx.Mailbox;
        THolder<IActor> actor(mailbox.DetachActor(controller.LocalId()));
        THolder<IActor> gate(makeGate(std::move(actor), notify));
        DoActorInit(TActivationContext::ActorSystem(), gate.Get(), controller, {});
        mailbox.AttachActor(controller.LocalId(), gate.Release());
    }, installed));

    // Both registering the installer and replacing the controller must run
    // on the controller's mailbox. Runtime observers cannot intercept its
    // self-sent events when the test uses real actor threads.
    using TInstallEvent = TEvents::TEvResumeRunnable;
    THolder<TInstallEvent> request = MakeHolder<TInstallEvent>(nullptr);
    request->Item = new TRegisterGateInstaller(std::move(installer));
    runtime.Send(new IEventHandle(controller, installed, request.Release(), TInstallEvent::EventFlags));
    UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(installed, TDuration::Seconds(30)),
        "Timed out installing the gate on actor " << controller);
    return controller;
}

template <typename TMakeGate>
TActorId InstallControllerGate(TTestEnv& env, ui64 controllerId, TMakeGate makeGate) {
    return InstallActorGate(env, ResolveTablet(env.GetRuntime(), controllerId), makeGate);
}

TActorId InstallWorkerRemovalGate(TTestEnv& env, ui64 controllerId, const TWorkerId& worker) {
    return InstallControllerGate(
        env,
        controllerId,
        [worker](THolder<IActor> actor, TActorId notify) {
            return new TWorkerRemovalGate(std::move(actor), worker, notify);
        });
}

void InstallRunWorkerBlocker(TTestEnv& env, ui64 controllerId, const THashSet<TWorkerId>& workers) {
    InstallControllerGate(
        env,
        controllerId,
        [workers](THolder<IActor> actor, TActorId) {
            return new TRunWorkerBlocker(std::move(actor), workers);
        });
}

void AssertDestinationMode(
        TTestEnv& env,
        const TString& path,
        NKikimrSchemeOp::TTableReplicationConfig::EReplicationMode expected)
{
    const auto actual = env.GetDescription(path).GetPathDescription().GetTable().GetReplicationConfig().GetMode();
    UNIT_ASSERT_VALUES_EQUAL_C(actual, expected, "Destination replication mode differs: " << path);
}

ui32 ReadPersistedStreamState(TTestActorRuntime& runtime, ui64 controllerId, const TWorkerId& worker) {
    const auto query = Sprintf(
        R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
            (return (AsList (SetResult 'Stream (SelectRow 'SrcStreams key '('State)))))
        ))",
        worker.ReplicationId(),
        worker.TargetId());
    const auto result = ReadControllerQuery(runtime, controllerId, query);
    return result.GetValue().GetStruct(0).GetOptional().GetOptional().GetStruct(0).GetOptional().GetUint32();
}

TReplication::EDstState ReadPersistedDstState(
        TTestActorRuntime& runtime,
        ui64 controllerId,
        const TWorkerId& worker)
{
    const auto query = Sprintf(
        R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (SetResult 'State (SelectRow 'Targets key '('DstState)))))
        ))",
        worker.ReplicationId(),
        worker.TargetId());
    const auto result = ReadControllerQuery(runtime, controllerId, query);
    const auto& row = result.GetValue().GetStruct(0).GetOptional().GetOptional();
    return static_cast<TReplication::EDstState>(row.GetStruct(0).GetOptional().GetUint32());
}

void SendHeartbeat(TTestEnv& env, ui64 controllerId, const TWorkerId& worker, const TRowVersion& version) {
    auto heartbeat = MakeHolder<TEvService::TEvHeartbeat>();
    worker.Serialize(*heartbeat->Record.MutableWorker());
    version.ToProto(heartbeat->Record.MutableVersion());
    env.SendAsync(controllerId, heartbeat.Release());
}

void SendWorkerStopped(TTestEnv& env, ui64 controllerId, const TWorkerId& worker) {
    env.SendAsync(controllerId, new TEvService::TEvWorkerStatus(worker,
        NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED));
}

void SendDataEnd(TTestEnv& env, ui64 controllerId, const TWorkerId& worker, const TVector<TWorkerId>& children) {
    auto dataEnd = MakeHolder<TEvService::TEvWorkerDataEnd>();
    worker.Serialize(*dataEnd->Record.MutableWorker());
    for (const auto& child : children) {
        dataEnd->Record.AddChildPartitionsIds(child.WorkerId());
    }
    env.SendAsync(controllerId, dataEnd.Release());
}

TVector<TWorkerId> MakeChildren(const TWorkerId& parent) {
    return {
        TWorkerId(parent.ReplicationId(), parent.TargetId(), parent.WorkerId() + 10),
        TWorkerId(parent.ReplicationId(), parent.TargetId(), parent.WorkerId() + 11),
    };
}

TVector<TWorkerId> EndWithChildren(TTestEnv& env, ui64 controllerId, const TWorkerId& parent) {
    const auto children = MakeChildren(parent);
    SendDataEnd(env, controllerId, parent, children);

    THashSet<TWorkerId> pending(children.begin(), children.end());
    while (!pending.empty()) {
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        pending.erase(TWorkerId::Parse(run->Get()->Record.GetWorker()));
    }

    return children;
}

THashSet<TWorkerId> GrabReleasedWorkers(TTestEnv& env, ui32 count) {
    THashSet<TWorkerId> released;
    for (ui32 i = 0; i < count; ++i) {
        const auto result = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        released.insert(TWorkerId::Parse(result->Get()->Record.GetWorker()));
    }
    return released;
}

template <typename TEvent>
typename TEvent::TPtr GrabEdgeEventWithin(TTestEnv& env, TDuration timeout) {
    auto& runtime = env.GetRuntime();
    const auto deadline = runtime.AllocateEdgeActor();
    runtime.GetActorSystem(0)->Schedule(timeout, IEventHandle::New(deadline, deadline, NActors::NewEvent<TEvents::TEvWakeup>()));
    for (;;) {
        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEvents<TEvent, TEvents::TEvWakeup>(handle);
        if (handle->Recipient == deadline) {
            return nullptr;
        }
        if (handle->GetTypeRewrite() == TEvent::EventType) {
            return IEventHandle::Downcast<TEvent>(std::move(handle));
        }
    }
}

std::pair<TWorkerId, TWorkerId> GrabStartedBaseAndIndexWorkers(TTestEnv& env) {
    std::optional<TWorkerId> base;
    std::optional<TWorkerId> index;
    for (ui32 i = 0; i < 2; ++i) {
        const auto run = GrabEdgeEventWithin<TEvService::TEvRunWorker>(env, TDuration::Seconds(30));
        UNIT_ASSERT_C(run, "Only " << i << " of 2 workers of the table were started");
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        if (TString(run->Get()->Record.GetCommand().GetRemoteTopicReader().GetTopicPath()).Contains("/by_value/")) {
            index = worker;
        } else {
            base = worker;
        }
    }
    UNIT_ASSERT(base && index);
    return {*base, *index};
}

std::pair<TWorkerId, TWorkerId> AttachBaseAndIndexWorkers(TTestEnv& env, const TReplicationTestInfo& info) {
    auto& runtime = env.GetRuntime();
    const auto first = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
    const auto second = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
    const bool firstIsIndex = first->Get()->Record.GetCommand().GetRemoteTopicReader().GetRetryOnSchemeError();
    const auto base = TWorkerId::Parse((firstIsIndex ? second : first)->Get()->Record.GetWorker());
    const auto index = TWorkerId::Parse((firstIsIndex ? first : second)->Get()->Record.GetWorker());
    AttachWorkers(env, info.ControllerId, {base, index});
    return {base, index};
}

NKikimrReplication::TIndexBuildState ReadIndexBuild(TTestEnv& env, ui64 controllerId, const TWorkerId& worker) {
    NKikimrMiniKQL::TResult result;
    const auto status = LocalQuery(env.GetRuntime(), controllerId, Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
        (return (AsList (SetResult 'Build (SelectRow 'Targets key '('IndexBuild)))))
    ))", worker.ReplicationId(), worker.TargetId()), result);
    UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
    const auto& row = result.GetValue().GetStruct(0).GetOptional();
    UNIT_ASSERT_C(row.HasOptional(), result.DebugString());
    const auto& value = row.GetOptional().GetStruct(0);
    UNIT_ASSERT_C(value.HasOptional(), result.DebugString());
    NKikimrReplication::TIndexBuildState build;
    UNIT_ASSERT(build.ParseFromString(value.GetOptional().GetBytes()));
    return build;
}

void WriteIndexBuild(TTestEnv& env, ui64 controllerId, const TWorkerId& worker, const NKikimrReplication::TIndexBuildState& build) {
    TStringBuilder escaped;
    for (const unsigned char c : build.SerializeAsString()) {
        escaped << Sprintf("\\x%02x", c);
    }
    NKikimrMiniKQL::TResult result;
    const auto status = LocalQuery(env.GetRuntime(), controllerId, Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
        (return (AsList (UpdateRow 'Targets key '('('IndexBuild (String '"%s"))))))
    ))", worker.ReplicationId(), worker.TargetId(), escaped.c_str()), result);
    UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
}

struct TIndexBuildTestEnv: public TTestEnv {
    const TReplicationTestInfo Info;
    const TWorkerId Base;
    NYdb::NTable::TTableClient Client;
    NYdb::NTable::TSession Session;

    explicit TIndexBuildTestEnv(const NTestHelpers::TFeatureFlags& flags = MakeIndexReplicationFlags(), bool globalConsistency = true)
        : TTestEnv(flags)
        , Info(StartReplication(*this, 1, "root@builtin", globalConsistency))
        , Base(TWorkerId::Parse(GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(GetSender())
            ->Get()->Record.GetWorker()))
        , Client(GetDriver(), NYdb::NTable::TClientSettings()
            .DiscoveryEndpoint(GetEndpoint())
            .Database(GetDatabase()))
        , Session(Client.CreateSession().GetValueSync().GetSession())
    {
        AttachWorkers(*this, Info.ControllerId, {Base});
    }

    void AddSourceIndex() {
        AddSyncIndex(Session, "/Root/table1", "by_value");
    }

    void ReportSchemaChange() {
        SendAsync(Info.ControllerId, MakeSchemaChangeReport(Base, MakeSyncIndexSchemaChange()));
        GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(GetSender());
    }

    TWorkerId StartIndexBuild() {
        AddSourceIndex();
        ReportSchemaChange();
        const auto run = GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        UNIT_ASSERT(worker.TargetId() != Base.TargetId());
        UNIT_ASSERT(run->Get()->Record.GetCommand().GetLocalTableWriter().GetIndexBuild());

        AttachWorkers(*this, Info.ControllerId, {Base, worker});
        return worker;
    }

    void CompleteBarrier() {
        CompleteSchemaChange(*this, Info.ControllerId, Base, MakeSyncIndexSchemaChange());
        SendHeartbeat(*this, Info.ControllerId, Base, TRowVersion(300, 0));
        WaitForAppliedSchemaBarrier(*this, Info.ControllerId, Base);
    }

    void AssertBuildPhase(const TWorkerId& worker, NKikimrReplication::TIndexBuildState::EPhase phase) {
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(ReadIndexBuild(*this, Info.ControllerId, worker).GetPhase()),
            static_cast<int>(phase));
    }

    void AssertIndexWriteOnly() {
        UNIT_ASSERT_VALUES_EQUAL(GetDescription("/Root/replica1").GetPathDescription()
            .GetTable().GetTableIndexes(0).GetState(), NKikimrSchemeOp::EIndexStateWriteOnly);
    }

    void AlterReplication(THolder<TEvController::TEvAlterReplication> request) {
        const auto result = Send<TEvController::TEvAlterReplicationResult>(Info.ControllerId, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
    }

    void StopWorker(const TWorkerId& expected) {
        const auto stop = GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), expected);
        SendWorkerStopped(*this, Info.ControllerId, expected);
    }

    void ReportProgress(const TWorkerId& worker, ui64 offset, const TRowVersion& heartbeat) {
        auto event = MakeHolder<TEvService::TEvIndexBuildProgress>();
        worker.Serialize(*event->Record.MutableWorker());
        auto& progress = *event->Record.MutableProgress();
        progress.SetOffset(offset);
        progress.SetSwitchOffset(1);
        TRowVersion(200, 9).ToProto(progress.MutableMaxVersion());
        heartbeat.ToProto(progress.MutableHeartbeat());
        Send<TEvService::TEvIndexBuildProgressResult>(Info.ControllerId, std::move(event));
    }

    auto RequestTxId(const TWorkerId& worker, ui64 step) {
        auto event = MakeHolder<TEvService::TEvGetTxId>(TVector<TRowVersion>{TRowVersion(step, 0)});
        worker.Serialize(*event->Record.MutableWorker());
        return Send<TEvService::TEvTxIdResult>(Info.ControllerId, std::move(event));
    }
};

THolder<TEvController::TEvAlterReplication> MakeAlterReplicationRequest(
        const TReplicationTestInfo& info, ui64 txId, bool sourceUnavailable = false)
{
    auto request = MakeHolder<TEvController::TEvAlterReplication>();
    info.PathId.ToProto(request->Record.MutablePathId());
    request->Record.MutableConfig()->CopyFrom(info.Config);
    auto& connection = *request->Record.MutableConfig()->MutableSrcConnectionParams();
    connection.MutableOAuthToken()->SetToken("root@builtin");
    if (sourceUnavailable) {
        connection.SetEndpoint("localhost:1");
    }

    request->Record.MutableOperationId()->SetTxId(txId);
    return request;
}

THolder<TEvController::TEvAlterReplication> MakeDoneRequest(const TReplicationTestInfo& info, ui64 txId) {
    auto request = MakeAlterReplicationRequest(info, txId, true);
    request->Record.MutableSwitchState()->MutableDone()->SetFailoverMode(
        NKikimrReplication::TReplicationState::TDone::FAILOVER_MODE_FORCE);
    return request;
}

void RequestPause(TTestEnv& env, const TReplicationTestInfo& info, ui64 txId) {
    auto request = MakeAlterReplicationRequest(info, txId);
    request->Record.MutableSwitchState()->MutablePaused();

    const auto result = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(request));
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
}

void RequestStandBy(TTestEnv& env, const TReplicationTestInfo& info, ui64 txId) {
    auto request = MakeAlterReplicationRequest(info, txId);
    request->Record.MutableSwitchState()->MutableStandBy();

    const auto result = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(request));
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
}

void RequestConfigUpdate(TTestEnv& env, const TReplicationTestInfo& info, ui64 txId) {
    auto request = MakeAlterReplicationRequest(info, txId);
    request->Record.MutableConfig()->MutableMetricsConfig()->SetLevel(
        NKikimrProto::NMetricsConfig::TMetricsConfig::LEVEL_DETAILED);

    const auto result = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(request));
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
}

void WaitForPaused(TTestEnv& env, const TReplicationTestInfo& info) {
    UNIT_ASSERT_C(WaitFor([&] {
        return DescribeReplication(env, info)->Get()->Record.GetState().HasPaused();
    }), "Replication did not pause: " << DescribeReplication(env, info)->Get()->Record.GetState());
}

void WaitForColumnCount(TTestEnv& env, const TString& path, ui32 expected) {
    UNIT_ASSERT_C(WaitFor([&] {
        return env.GetDescription(path).GetPathDescription().GetTable().ColumnsSize() == expected;
    }, 50, TDuration::MilliSeconds(20)), "Destination column count differs: " << path);
}

std::optional<bool> ReadStreamSchemaChanges(TTestEnv& env, ui64 controllerId, const TWorkerId& worker) {
    NKikimrMiniKQL::TResult result;
    const auto status = LocalQuery(env.GetRuntime(), controllerId, Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
        (return (AsList (SetResult 'Capability (SelectRow 'SrcStreams key '('SchemaChanges)))))
    ))", worker.ReplicationId(), worker.TargetId()), result);
    UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
    const auto& row = result.GetValue().GetStruct(0).GetOptional();
    UNIT_ASSERT_C(row.HasOptional(), result.DebugString());
    const auto& capability = row.GetOptional().GetStruct(0);
    return capability.HasOptional() ? std::make_optional(capability.GetOptional().GetBool()) : std::nullopt;
}

bool HasSchemaBarrierWorker(TTestEnv& env, ui64 controllerId, const TWorkerId& worker) {
    NKikimrMiniKQL::TResult result;
    const auto status = LocalQuery(env.GetRuntime(), controllerId, Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu)) '('WorkerId (Uint64 '%lu))))
        (return (AsList (SetResult 'Worker (SelectRow 'SchemaBarrierWorkers key '('Reported)))))
    ))", worker.ReplicationId(), worker.TargetId(), worker.WorkerId()), result);
    UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
    return result.GetValue().GetStruct(0).GetOptional().HasOptional();
}

bool SourceStreamsReady(TTestEnv& env, const TReplicationTestInfo& info, ui32 expectedTargets) {
    const auto description = DescribeReplication(env, info);
    const auto& record = description->Get()->Record;
    if (static_cast<ui32>(record.TargetsSize()) != expectedTargets) {
        return false;
    }

    for (const auto& target : record.GetTargets()) {
        const TWorkerId worker(1, target.GetId(), 0);
        if (!ReadStreamSchemaChanges(env, info.ControllerId, worker).has_value()) {
            return false;
        }
    }
    return true;
}

void ClearStreamSchemaChanges(TTestEnv& env, ui64 controllerId, const TWorkerId& worker) {
    NKikimrMiniKQL::TResult result;
    const auto status = LocalQuery(env.GetRuntime(), controllerId, Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
        (return (AsList (UpdateRow 'SrcStreams key '('('SchemaChanges (Null))))))
    ))", worker.ReplicationId(), worker.TargetId()), result);
    UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
    UNIT_ASSERT(!ReadStreamSchemaChanges(env, controllerId, worker).has_value());
}

std::optional<ui64> ReadWorkerHeartbeatStep(TTestEnv& env, ui64 controllerId, const TWorkerId& worker) {
    NKikimrMiniKQL::TResult result;
    const auto status = LocalQuery(env.GetRuntime(), controllerId, Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu)) '('WorkerId (Uint64 '%lu))))
        (return (AsList (SetResult 'Worker (SelectRow 'Workers key '('HeartbeatVersionStep)))))
    ))", worker.ReplicationId(), worker.TargetId(), worker.WorkerId()), result);
    UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
    const auto& row = result.GetValue().GetStruct(0).GetOptional();
    if (!row.HasOptional()) {
        return std::nullopt;
    }
    return row.GetOptional().GetStruct(0).GetOptional().GetUint64();
}

void EraseWorkerRow(TTestEnv& env, ui64 controllerId, const TWorkerId& worker) {
    NKikimrMiniKQL::TResult result;
    const auto status = LocalQuery(env.GetRuntime(), controllerId, Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu)) '('WorkerId (Uint64 '%lu))))
        (return (AsList (EraseRow 'Workers key)))
    ))", worker.ReplicationId(), worker.TargetId(), worker.WorkerId()), result);
    UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
}

void QueueWorkerRemoval(TTestEnv& env, ui64 controllerId, const TWorkerId& worker) {
    env.SendAsync(controllerId, NActors::NewEvent<TEvPrivate::TEvRemoveWorker>(
        worker.ReplicationId(), worker.TargetId(), worker.WorkerId()));
    const auto stop = env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
    UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), worker);
}

std::pair<TWorkerId, TWorkerId> AttachWorkersOfTwoTargets(TTestEnv& env, const TReplicationTestInfo& info) {
    auto& runtime = env.GetRuntime();
    const auto firstRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
    const auto secondRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
    const auto first = TWorkerId::Parse(firstRun->Get()->Record.GetWorker());
    const auto second = TWorkerId::Parse(secondRun->Get()->Record.GetWorker());
    UNIT_ASSERT_VALUES_UNEQUAL(first.TargetId(), second.TargetId());

    AttachWorkers(env, info.ControllerId, {first, second});
    DescribeReplication(env, info);
    return {first, second};
}

struct TSchemaAltererTestEnv {
    TTestActorRuntime Runtime;
    TActorId Parent;
    TActorId Allocator;
    TActorId PipeCache;
    TActorId Alterer;
    TPathId DstPathId = TPathId(1, 1);
    NKikimrReplication::TSchemaChange Schema;

    TSchemaAltererTestEnv(const NKikimrReplication::TSchemaChange& schema, ui64 dstAlterTxId,
            bool stopBeforeTableChange = false, bool globalConsistency = false, bool schemaSync = false,
            bool asyncIndexReplication = false, const THashSet<TString>& notReplicatedIndexes = {},
            const TString& recoveredBuildIndex = {})
        : Schema(schema)
    {
        Runtime.Initialize(TAppPrepare().Unwrap());
        Runtime.GetAppData().FeatureFlags.SetEnableAsyncIndexReplication(asyncIndexReplication);
        Parent = Runtime.AllocateEdgeActor();
        Allocator = Runtime.AllocateEdgeActor();
        PipeCache = Runtime.AllocateEdgeActor();
        Runtime.RegisterService(MakeTxProxyID(), Allocator);

        const TSchemaChangeDstAlterSettings settings{
            .TxId = dstAlterTxId,
            .StopBeforeTableChange = stopBeforeTableChange,
            .GlobalConsistency = globalConsistency,
            .SchemaSync = schemaSync,
            .NotReplicatedIndexes = notReplicatedIndexes,
            .RecoveredBuildIndex = recoveredBuildIndex,
        };
        Alterer = Runtime.Register(CreateSchemaChangeDstAlterer(Parent, DstPathId.OwnerId,
            1, 1, TReplication::ETargetKind::Table, DstPathId, Schema, settings));

        Runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(Allocator);
        NTxProxy::TTxProxyServices services;
        services.LeaderPipeCache = PipeCache;
        Runtime.Send(Alterer, Allocator,
            new TEvTxUserProxy::TEvAllocateTxIdResult(dstAlterTxId + 1, services, {}));
    }

    void ReplyMatchingDescription(bool withExtraFamily = false, bool withIndex = false,
            bool withoutExtraColumn = false)
    {
        const auto request = Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvDescribeScheme::EventType);

        auto description = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
        description->Record.SetStatus(NKikimrScheme::StatusSuccess);
        description->Record.SetPath("/Root/replica1");
        auto* table = description->Record.MutablePathDescription()->MutableTable();
        for (const auto& column : Schema.GetColumns()) {
            if (withoutExtraColumn && column.GetName() == "extra") {
                continue;
            }

            auto* current = table->AddColumns();
            current->SetName(column.GetName());
            current->SetType(column.GetType());
        }

        for (const auto& key : Schema.GetPrimaryKeyColumnNames()) {
            table->AddKeyColumnNames(key);
        }

        if (withExtraFamily) {
            auto* family = table->MutablePartitionConfig()->AddColumnFamilies();
            family->SetId(1);
            family->SetName("manual");
        }

        if (withIndex) {
            auto* index = table->AddTableIndexes();
            index->SetName("by_value");
            index->SetType(NKikimrSchemeOp::EIndexTypeGlobal);
            index->SetState(NKikimrSchemeOp::EIndexStateReady);
            index->AddKeyColumnNames("value");
        }

        Runtime.Send(Alterer, PipeCache, description.Release());
    }

    NKikimrSchemeOp::TModifyScheme GrabAlter() {
        const auto proposal = Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(proposal->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType);
        return static_cast<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction*>(
            proposal->Get()->Ev.Get())->Record.GetTransaction(0);
    }

    void CompleteAlter(ui64 txId) {
        Runtime.Send(Alterer, PipeCache, new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult(txId));
    }

    void ExpectUnlink() {
        const auto unlink = Runtime.GrabEdgeEvent<TEvPipeCache::TEvUnlink>(PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(unlink->Get()->TabletId, DstPathId.OwnerId);
    }
};

struct TImportedReplicationInfo {
    TReplicationTestInfo Info;
    ui64 TargetId = 0;
    TPathId DstPathId;
};

void CompleteDestinationImport(TTestEnv& env, const TReplicationTestInfo& info, ui64 targetId) {
    UNIT_ASSERT(WaitFor([&] {
        if (!env.GetRuntime().IsRealThreads()) {
            env.GetRuntime().SimulateSleep(TDuration::MilliSeconds(100));
        }
        NKikimrMiniKQL::TResult result;
        const auto status = LocalQuery(env.GetRuntime(), info.ControllerId, Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '1)) '('Id (Uint64 '%lu))))
            (return (AsList (SetResult 'State (SelectRow 'Targets key '('DstState)))))
        ))", targetId), result);
        UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
        const auto& row = result.GetValue().GetStruct(0).GetOptional();
        return row.HasOptional() && row.GetOptional().GetStruct(0).GetOptional().GetUint32()
            == static_cast<ui32>(TReplication::EDstState::WaitingImport);
    }));
    const auto description = env.GetDescription("/Root/replica1");
    UNIT_ASSERT_VALUES_EQUAL(description.GetPathDescription().GetTable().GetReplicationConfig().GetImportState(),
        NKikimrSchemeOp::TTableReplicationConfig::WAITING_IMPORT);

    const ui64 txId = 100500;
    const auto schemeShardId = env.GetSchemeshardId("/Root/replica1");
    auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShardId);
    auto& tx = *request->Record.AddTransaction();
    tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
    tx.SetInternal(true);
    env.GetPathId("/Root/replica1").ToProto(tx.MutableAlterTable()->MutablePathId());
    auto& config = *tx.MutableAlterTable()->MutableReplicationConfig();
    config = description.GetPathDescription().GetTable().GetReplicationConfig();
    config.SetImportState(NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
    const auto result = env.Send<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(
        schemeShardId, std::move(request));
    UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
        result->Get()->Record.GetReason());
    env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(schemeShardId,
        new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(txId));
}

TImportedReplicationInfo StartImportedReplication(TTestEnv& env) {
    env.GetRuntime().GetAppData().ReplicationConfig.SetInitialScan(false);
    const auto info = StartReplication(env);
    UNIT_ASSERT(!info.Config.GetInitialScan());

    ui64 targetId = 0;
    bool foundTarget = false;
    for (ui32 attempt = 0; attempt < 50; ++attempt) {
        const auto result = DescribeReplication(env, info);
        if (result->Get()->Record.TargetsSize() == 1) {
            for (const auto& target : result->Get()->Record.GetTargets()) {
                if (target.GetDstPath() == "/Root/replica1") {
                    targetId = target.GetId();
                    foundTarget = true;
                }
            }
            if (foundTarget) {
                break;
            }
        }
        Sleep(TDuration::MilliSeconds(100));
    }
    UNIT_ASSERT(foundTarget);

    // Destination creation follows source stream creation. Wait for both so
    // workers can resolve the real topic when the replication is resumed.
    CompleteDestinationImport(env, info, targetId);

    auto resume = MakeAlterReplicationRequest(info, 99);
    resume->Record.MutableSwitchState()->MutableStandBy();
    const auto resumed = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(resume));
    UNIT_ASSERT_VALUES_EQUAL(resumed->Get()->Record.GetStatus(),
        NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
    return {info, targetId, env.GetPathId("/Root/replica1")};
}

void AssertEventuallyDone(TTestEnv& env, const TReplicationTestInfo& info) {
    UNIT_ASSERT_C(WaitFor([&] {
        return DescribeReplication(env, info)->Get()->Record.GetState().HasDone();
    }, 150), DescribeReplication(env, info)->Get()->Record.GetState().DebugString());
}

void AssertDestinationWritable(TTestEnv& env) {
    UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription()
        .GetTable().GetReplicationConfig().GetMode(),
        NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
}

void AssertIndexCancellationCleanedUp(TIndexBuildTestEnv& env) {
    AssertDestinationWritable(env);
    UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription()
        .GetTable().TableIndexesSize(), 0);

    // A new build needs the same per-table snapshot slot. This fails if
    // cancellation removed only the index and leaked its snapshot.
    AddSyncIndex(env.Session, "/Root/replica1", "after_done");
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(ReplicationCreation) {
    Y_UNIT_TEST(InitialScanDisabledCreatesWaitingImportDestination) {
        // SDK requests use real gRPC threads, so keep actor timers on real time too.
        TTestEnv env;
        const TString destination = "/Root/replica1";
        const auto missingDestinationStatus = static_cast<int>(NKikimrScheme::StatusPathDoesNotExist);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription(destination).GetSchemeStatus(), missingDestinationStatus);

        const auto info = StartReplication(env, 1, "root@builtin", false, false,
            NKikimrSchemeOp::EIndexTypeGlobal, true, false);
        UNIT_ASSERT(!info.Config.GetInitialScan());
        // Destination creation follows source stream creation. Observe the
        // persisted result instead of actor registration or private events.
        UNIT_ASSERT(WaitFor([&] {
            return env.GetDescription(destination).GetPathDescription().GetTable().GetReplicationConfig().GetImportState()
                == NKikimrSchemeOp::TTableReplicationConfig::WAITING_IMPORT;
        }));

        const auto state = DescribeReplication(env, info);
        UNIT_ASSERT_C(state->Get()->Record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS,
            state->Get()->Record.DebugString());
        UNIT_ASSERT_C(state->Get()->Record.GetState().HasPaused(), state->Get()->Record.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(state->Get()->Record.TargetsSize(), 1);
        const auto targetId = state->Get()->Record.GetTargets(0).GetId();
        // The committed stream capability proves source setup has completed.
        UNIT_ASSERT(ReadStreamSchemaChanges(env, info.ControllerId, TWorkerId(1, targetId, 0)).has_value());
        const auto placeholderId = env.GetPathId(destination);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription(destination).GetPathDescription().GetTable().GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);

        // Reloading the ready source stream also exercises target progress during startup.
        RestartController(env, info.ControllerId);
        const auto restarted = DescribeReplication(env, info);
        UNIT_ASSERT_C(restarted->Get()->Record.GetState().HasPaused(), restarted->Get()->Record.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(restarted->Get()->Record.TargetsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId(destination), placeholderId);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription(destination).GetPathDescription().GetTable().GetReplicationConfig().GetImportState(),
            NKikimrSchemeOp::TTableReplicationConfig::WAITING_IMPORT);
    }

    Y_UNIT_TEST_TWIN(InitialScan, ConfigInitialScan) {
        for (const auto initialScan : TVector<TMaybe<bool>>{Nothing(), false, true}) {
            TTestEnv env;
            env.GetRuntime().GetAppData().ReplicationConfig.SetInitialScan(ConfigInitialScan);
            const bool expectedInitialScan = initialScan.GetOrElse(ConfigInitialScan);
            const auto info = StartReplication(env, 1, "root@builtin", false, false,
                NKikimrSchemeOp::EIndexTypeGlobal, true, initialScan);
            UNIT_ASSERT_VALUES_EQUAL(info.Config.GetInitialScan(), expectedInitialScan);

            const auto desc = env.GetDescription("/Root/replication").GetPathDescription().GetReplicationDescription();
            UNIT_ASSERT_VALUES_EQUAL(desc.GetState().HasPaused(), !expectedInitialScan);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetState().HasStandBy(), expectedInitialScan);
        }
    }

    Y_UNIT_TEST_TWIN(RowStreamPartitioning, KeyRangeEnabled) {
        // given
        NTestHelpers::TFeatureFlags flags;
        flags.FeatureFlags.SetEnableCdcKeyRangePartitioning(KeyRangeEnabled);
        TTestEnv env(flags, true, NTestHelpers::ERuntimeMode::Simulated);

        // when
        const auto info = StartReplication(env);
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());

        // then
        UNIT_ASSERT(info.Config.GetConsistencySettings().HasRow());
        const auto table = env.GetDescription("/Root/table1");
        const auto& streams = table.GetPathDescription().GetTable().GetCdcStreams();
        UNIT_ASSERT_VALUES_EQUAL_C(streams.size(), 1, table.DebugString());
        const auto& stream = streams.at(0);
        UNIT_ASSERT_VALUES_EQUAL(stream.GetResolvedTimestampsIntervalMs(), 0);
        UNIT_ASSERT(stream.HasPartitioningMode());
        if (KeyRangeEnabled) {
            UNIT_ASSERT_VALUES_EQUAL(stream.GetPartitioningMode(), NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(stream.GetPartitioningMode(), NKikimrSchemeOp::ECdcStreamPartitioningModeDirect);
        }

        const TString topicPath = TStringBuilder() << "/Root/table1/" << stream.GetName() << "/streamImpl";
        const auto topic = env.GetDescription(topicPath);
        UNIT_ASSERT_VALUES_EQUAL_C(topic.GetSchemeStatus(), NKikimrScheme::StatusSuccess, topic.DebugString());
        const auto& config = topic.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(config.GetSplitByPartitionKey(), KeyRangeEnabled);
    }

    Y_UNIT_TEST(ShouldWarnAboutSourceAsyncIndexWhenAsyncIndexReplicationDisabled) {
        // given
        NTestHelpers::TFeatureFlags flags;
        flags.SetEnableAsyncIndexReplication(false);
        TTestEnv env(flags, true, NTestHelpers::ERuntimeMode::Simulated);

        // when
        const auto info = StartReplication(env, 1, "root@builtin", false, true, NKikimrSchemeOp::EIndexTypeGlobalAsync);
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());

        // then
        const auto description = DescribeReplication(env, info);
        const auto& record = description->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(record.TargetsSize(), 1, record.ShortDebugString());
        const auto& target = record.GetTargets(0);
        UNIT_ASSERT_VALUES_EQUAL_C(target.IssuesSize(), 1, target.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(target.GetIssues(0).severity(), static_cast<ui32>(NYdb::NIssue::ESeverity::Warning));
        UNIT_ASSERT_STRING_CONTAINS(target.GetIssues(0).message(), "by_value");
    }
}

Y_UNIT_TEST_SUITE(StatsDescription) {
    TReplicationTestInfo StartPausedReplicationWithSourceStreams(TTestEnv& env, ui32 targetCount = 1) {
        auto& runtime = env.GetRuntime();
        UNIT_ASSERT(!runtime.IsRealThreads());
        runtime.GetAppData().ReplicationConfig.SetInitialScan(false);
        for (ui32 i = 1; i <= targetCount; ++i) {
            CreateSourceTable(env, Sprintf("bootstrap%u", i));
        }
        THashSet<ui64> streams;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->GetTypeRewrite() == TEvPrivate::EvCreateStreamResult && ev->HasEvent()) {
                // Private event numbers are shared with unrelated actors.
                if (const auto* result = dynamic_cast<TEvPrivate::TEvCreateStreamResult*>(ev->GetBase())) {
                    UNIT_ASSERT_C(result->IsSuccess(), result->Status.GetIssues().ToString());
                    streams.insert(result->TargetId);
                }
            }
        });
        const auto info = StartReplication(env, targetCount);
        runtime.WaitFor("source stream setup", [&] { return streams.size() == targetCount; },
            TDuration::Seconds(60) * targetCount);
        return info;
    }

    THolder<TEvController::TEvDescribeReplication> MakeStatsRequest(const TReplicationTestInfo& info) {
        auto request = MakeHolder<TEvController::TEvDescribeReplication>();
        info.PathId.ToProto(request->Record.MutablePathId());
        request->Record.SetIncludeStats(true);
        return request;
    }

    TEvController::TEvDescribeReplicationResult::TPtr DescribeStats(
            TTestEnv& env,
            const TReplicationTestInfo& info,
            TDuration timeout = TDuration::Seconds(1))
    {
        env.SendAsync(info.ControllerId, MakeStatsRequest(info));
        auto result = env.GetRuntime().GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
            env.GetSender(),
            timeout);
        UNIT_ASSERT_C(result, "Stats describe did not finish within " << timeout);
        UNIT_ASSERT(result->Get()->Record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.TargetsSize(), 1);
        const auto& target = result->Get()->Record.GetTargets(0);
        UNIT_ASSERT_VALUES_EQUAL(target.GetSrcPath(), "/Root/table1");
        UNIT_ASSERT_VALUES_EQUAL(target.GetDstPath(), "/Root/replica1");
        return result;
    }

    Y_UNIT_TEST(DoneWithoutSourceAndAfterRestart) {
        TTestEnv env;
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().ReplicationConfig.SetInitialScan(false);
        CreateSourceTable(env, "bootstrap");
        const auto info = StartReplication(env);
        UNIT_ASSERT(WaitFor([&] {
            return SourceStreamsReady(env, info, 1);
        }));
        const auto before = DescribeStats(env, info, TDuration::Seconds(10));
        const auto stream = before->Get()->Record.GetTargets(0).GetSrcStreamName();
        UNIT_ASSERT(stream);

        const auto gate = InstallControllerGate(
            env,
            info.ControllerId,
            [](THolder<IActor> actor, TActorId notify) {
                return new TDstAlterResultGate(std::move(actor), notify);
            });
        auto done = MakeDoneRequest(info, 117);
        auto& credentials = *done->Record.MutableConfig()->MutableSrcConnectionParams()->MutableOAuthToken();
        credentials.ClearToken();
        credentials.SetTokenSecretName("unavailable-source-secret");
        const auto altered = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(done));
        UNIT_ASSERT_VALUES_EQUAL(
            altered->Get()->Record.GetStatus(),
            NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(
            runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TDstAlterResultGate::Blocked);
        // Desired DONE must also stay independent of source statistics while
        // destination cleanup is still pending.
        const auto pending = DescribeStats(env, info);
        UNIT_ASSERT(!pending->Get()->Record.GetState().HasDone());
        UNIT_ASSERT_VALUES_EQUAL(pending->Get()->Record.GetTargets(0).GetSrcStreamName(), stream);
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TDstAlterResultGate::Release));
        AssertEventuallyDone(env, info);

        for (const bool restart : {false, true}) {
            if (restart) {
                RestartController(env, info.ControllerId);
            }
            const auto result = DescribeStats(env, info);
            UNIT_ASSERT(result->Get()->Record.GetState().HasDone());
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetTargets(0).GetSrcStreamName(), stream);
            UNIT_ASSERT(!result->Get()->Record.GetTargets(0).HasInitialScanProgress());
        }
    }

    Y_UNIT_TEST(MissingProxy) {
        TTestEnv env;
        env.GetRuntime().GetAppData().ReplicationConfig.SetInitialScan(false);
        CreateSourceTable(env, "bootstrap");
        const auto info = StartReplication(env);
        UNIT_ASSERT(WaitFor([&] { return DescribeReplication(env, info)->Get()->Record.TargetsSize() == 1; }));
        auto update = MakeAlterReplicationRequest(info, 118);
        auto& credentials = *update->Record.MutableConfig()->MutableSrcConnectionParams()->MutableOAuthToken();
        credentials.ClearToken();
        credentials.SetTokenSecretName("unavailable-source-secret");
        const auto altered = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(update));
        UNIT_ASSERT_VALUES_EQUAL(
            altered->Get()->Record.GetStatus(),
            NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        DescribeStats(env, info);
    }

    Y_UNIT_TEST_TWIN(CredentialsDuringStatsRequest, ReplyPending) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartPausedReplicationWithSourceStreams(env);
        TActorId describer;
        TAutoPtr<IEventHandle> delayed;
        bool block = true;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (!block) {
                return;
            }
            if (ev->GetTypeRewrite() == TEvYdbProxy::EvDescribeTableRequest) {
                const auto activity = runtime.FindActor(ev->Sender)->GetActivityType();
                if (activity != NKikimrServices::TActivity::REPLICATION_CONTROLLER_TARGET_DESCRIBER) {
                    return;
                }

                describer = ev->Sender;
                if (!ReplyPending) {
                    delayed = std::move(ev);
                }
                return;
            }
            if (!ReplyPending || !describer) {
                return;
            }
            if (ev->GetTypeRewrite() == TEvYdbProxy::EvDescribeTableResponse
                && ev->GetRecipientRewrite() == describer)
            {
                delayed = std::move(ev);
            }
        });
        const auto statsSender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, info.ControllerId, statsSender, MakeStatsRequest(info).Release());
        runtime.WaitFor("pending source stats", [&] { return bool(delayed); }, TDuration::Seconds(30));
        // Both an unsent request and an accepted request with a lost reply must
        // finish promptly when their connection is replaced, before the timer.
        auto update = MakeAlterReplicationRequest(info, 119);
        update->Record.MutableConfig()->MutableSrcConnectionParams()->MutableOAuthToken()->SetToken("");
        const auto altered = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(update));
        UNIT_ASSERT_VALUES_EQUAL(
            altered->Get()->Record.GetStatus(),
            NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        const auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
            statsSender,
            TDuration::Seconds(1));
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Get()->Record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.TargetsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetTargets(0).GetSrcPath(), "/Root/table1");

        block = false;
        runtime.Send(delayed.Release());
        // The old response cannot reply twice or affect a new stats request.
        DescribeStats(env, info, TDuration::Seconds(10));
        UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
            statsSender,
            TDuration::MilliSeconds(100)));
    }

    Y_UNIT_TEST(UnresponsiveProxyReturnsPartialStats) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartPausedReplicationWithSourceStreams(env, 2);
        const auto description = DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(description->Get()->Record.TargetsSize(), 2);
        const auto first = description->Get()->Record.GetTargets(0);
        ui32 requests = 0;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableRequest>(
            [&](TEvYdbProxy::TEvDescribeTableRequest::TPtr& ev) {
                const auto activity = runtime.FindActor(ev->Sender)->GetActivityType();
                if (activity != NKikimrServices::TActivity::REPLICATION_CONTROLLER_TARGET_DESCRIBER) {
                    return;
                }
                ++requests;
                if (ev->Cookie == first.GetId()) {
                    Ydb::Table::DescribeTableResult table;
                    auto& stream = *table.add_changefeeds();
                    stream.set_name(first.GetSrcStreamName());
                    stream.mutable_initial_scan_progress()->set_parts_total(4);
                    stream.mutable_initial_scan_progress()->set_parts_completed(1);
                    runtime.Send(IEventHandle::New(
                        ev->Sender,
                        ev->GetRecipientRewrite(),
                        NActors::NewEvent<TEvYdbProxy::TEvDescribeTableResponse>(
                            NYdb::TStatus(NYdb::EStatus::SUCCESS, {}),
                            std::move(table),
                            NYdb::NTable::TDescribeTableSettings()),
                        0,
                        ev->Cookie));
                }
                // The other request is accepted but never answered.
                ev.Reset();
            });
        env.SendAsync(info.ControllerId, MakeStatsRequest(info));
        const auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
            env.GetSender(),
            TDuration::Seconds(6));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(requests, 2);
        UNIT_ASSERT(result->Get()->Record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.TargetsSize(), 2);
        for (const auto& target : result->Get()->Record.GetTargets()) {
            UNIT_ASSERT_VALUES_EQUAL(target.HasInitialScanProgress(), target.GetId() == first.GetId());
            if (target.GetId() == first.GetId()) {
                UNIT_ASSERT_VALUES_EQUAL(target.GetInitialScanProgress(), 25);
            }
        }
        UNIT_ASSERT(!result->Get()->Record.GetState().GetStandBy().HasInitialScanProgress());
    }

    bool IsDescriberRequest(TTestActorRuntime& runtime, const TActorId& sender) {
        const auto* actor = runtime.FindActor(sender);
        return actor && actor->GetActivityType() == NKikimrServices::TActivity::REPLICATION_CONTROLLER_TARGET_DESCRIBER;
    }

    Y_UNIT_TEST(ConcurrentRequestsShareDescriber) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        constexpr ui32 targets = 2;
        constexpr ui32 callers = 10;
        const auto info = StartPausedReplicationWithSourceStreams(env, targets);
        THashMap<ui64, TString> streams;
        const auto description = DescribeReplication(env, info);
        for (const auto& target : description->Get()->Record.GetTargets()) {
            streams.emplace(target.GetId(), target.GetSrcStreamName());
        }
        ui32 requests = 0;
        TVector<TAutoPtr<IEventHandle>> held;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableRequest>(
            [&](TEvYdbProxy::TEvDescribeTableRequest::TPtr& ev) {
                if (IsDescriberRequest(runtime, ev->Sender)) {
                    ++requests;
                    held.emplace_back(ev.Release());
                }
            });

        for (ui32 i = 0; i < callers; ++i) {
            env.SendAsync(info.ControllerId, MakeStatsRequest(info));
        }
        runtime.WaitFor("describer requests", [&] { return held.size() == targets; }, TDuration::Seconds(30));
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        // Answer with finished changefeeds: the real source may still be scanning, which is not cached.
        for (auto& ev : held) {
            Ydb::Table::DescribeTableResult table;
            auto& changefeed = *table.add_changefeeds();
            changefeed.set_name(streams.at(ev->Cookie));
            changefeed.set_state(Ydb::Table::ChangefeedDescription::STATE_ENABLED);
            runtime.Send(IEventHandle::New(
                ev->Sender,
                ev->GetRecipientRewrite(),
                NActors::NewEvent<TEvYdbProxy::TEvDescribeTableResponse>(
                    NYdb::TStatus(NYdb::EStatus::SUCCESS, {}),
                    std::move(table),
                    NYdb::NTable::TDescribeTableSettings()),
                0,
                ev->Cookie));
        }
        held.clear();
        for (ui32 i = 0; i < callers; ++i) {
            const auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
                env.GetSender(),
                TDuration::Seconds(10));
            UNIT_ASSERT(result);
            UNIT_ASSERT(result->Get()->Record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.TargetsSize(), targets);
        }
        UNIT_ASSERT_VALUES_EQUAL(requests, targets);

        // Changefeeds without an initial scan in progress are not described again.
        for (ui32 i = 0; i < callers; ++i) {
            env.SendAsync(info.ControllerId, MakeStatsRequest(info));
        }
        for (ui32 i = 0; i < callers; ++i) {
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
                env.GetSender(),
                TDuration::Seconds(10)));
        }
        UNIT_ASSERT_VALUES_EQUAL(requests, targets);
    }

    Y_UNIT_TEST(FinishedInitialScanIsNotDescribedAgain) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartPausedReplicationWithSourceStreams(env, 2);
        const auto description = DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(description->Get()->Record.TargetsSize(), 2);
        const auto done = description->Get()->Record.GetTargets(0);
        const auto scanning = description->Get()->Record.GetTargets(1);
        TVector<ui64> requests;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableRequest>(
            [&](TEvYdbProxy::TEvDescribeTableRequest::TPtr& ev) {
                if (!IsDescriberRequest(runtime, ev->Sender)) {
                    return;
                }
                requests.push_back(ev->Cookie);
                const bool isDone = ev->Cookie == done.GetId();
                Ydb::Table::DescribeTableResult table;
                auto& stream = *table.add_changefeeds();
                stream.set_name(isDone ? done.GetSrcStreamName() : scanning.GetSrcStreamName());
                stream.set_state(isDone
                    ? Ydb::Table::ChangefeedDescription::STATE_ENABLED
                    : Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN);
                stream.mutable_initial_scan_progress()->set_parts_total(4);
                stream.mutable_initial_scan_progress()->set_parts_completed(isDone ? 4 : 1);
                runtime.Send(IEventHandle::New(
                    ev->Sender,
                    ev->GetRecipientRewrite(),
                    NActors::NewEvent<TEvYdbProxy::TEvDescribeTableResponse>(
                        NYdb::TStatus(NYdb::EStatus::SUCCESS, {}),
                        std::move(table),
                        NYdb::NTable::TDescribeTableSettings()),
                    0,
                    ev->Cookie));
                ev.Reset();
            });

        for (ui32 i = 1; i <= 3; ++i) {
            env.SendAsync(info.ControllerId, MakeStatsRequest(info));
            const auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
                env.GetSender(),
                TDuration::Seconds(10));
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.TargetsSize(), 2);
            for (const auto& target : result->Get()->Record.GetTargets()) {
                UNIT_ASSERT(target.HasInitialScanProgress());
                UNIT_ASSERT_VALUES_EQUAL(target.GetInitialScanProgress(), target.GetId() == done.GetId() ? 100 : 25);
            }
            UNIT_ASSERT_VALUES_EQUAL(requests.size(), i + 1);
            UNIT_ASSERT_VALUES_EQUAL(Count(requests, done.GetId()), 1);
        }
    }

    Y_UNIT_TEST(RecreatedStreamIsDescribedAgain) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().ReplicationConfig.SetInitialScan(false);
        CreateSourceTable(env, "bootstrap");
        bool rejectSource = true;
        bool streamReady = false;
        auto setupObserver = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (!ev->HasEvent()) {
                return;
            }
            if (rejectSource && ev->GetTypeRewrite() == TEvYdbProxy::EvAlterTableRequest) {
                runtime.Send(IEventHandle::New(ev->Sender, ev->Recipient,
                    NActors::NewEvent<TEvYdbProxy::TEvAlterTableResponse>(NYdb::TStatus(NYdb::EStatus::UNAUTHORIZED, {})),
                    0, ev->Cookie));
                ev.Reset();
                rejectSource = false;
                return;
            }
            if (const auto* result = dynamic_cast<TEvPrivate::TEvCreateStreamResult*>(ev->GetBase())) {
                streamReady = result->IsSuccess();
            }
        });
        const auto info = StartReplication(env);
        runtime.WaitFor("failed source setup", [&] {
            return DescribeReplication(env, info)->Get()->Record.GetState().HasError();
        });
        const auto failed = DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(failed->Get()->Record.TargetsSize(), 1);
        const auto streamName = failed->Get()->Record.GetTargets(0).GetSrcStreamName();
        UNIT_ASSERT(streamName);

        ui32 requests = 0;
        ui32 completed = 4;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableRequest>(
            [&](TEvYdbProxy::TEvDescribeTableRequest::TPtr& ev) {
                if (!IsDescriberRequest(runtime, ev->Sender)) {
                    return;
                }
                ++requests;
                Ydb::Table::DescribeTableResult table;
                auto& stream = *table.add_changefeeds();
                stream.set_name(streamName);
                stream.set_state(completed == 4
                    ? Ydb::Table::ChangefeedDescription::STATE_ENABLED
                    : Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN);
                stream.mutable_initial_scan_progress()->set_parts_total(4);
                stream.mutable_initial_scan_progress()->set_parts_completed(completed);
                runtime.Send(IEventHandle::New(
                    ev->Sender,
                    ev->GetRecipientRewrite(),
                    NActors::NewEvent<TEvYdbProxy::TEvDescribeTableResponse>(
                        NYdb::TStatus(NYdb::EStatus::SUCCESS, {}),
                        std::move(table),
                        NYdb::NTable::TDescribeTableSettings()),
                    0,
                    ev->Cookie));
                ev.Reset();
            });
        auto progress = [&] {
            env.SendAsync(info.ControllerId, MakeStatsRequest(info));
            const auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
                env.GetSender(),
                TDuration::Seconds(10));
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.TargetsSize(), 1);
            UNIT_ASSERT(result->Get()->Record.GetTargets(0).HasInitialScanProgress());
            return result->Get()->Record.GetTargets(0).GetInitialScanProgress();
        };

        // The source still reports a finished changefeed under the stream name, but an Error stream is not cached.
        UNIT_ASSERT_VALUES_EQUAL(progress(), 100);
        UNIT_ASSERT_VALUES_EQUAL(progress(), 100);
        UNIT_ASSERT_VALUES_EQUAL(requests, 2);
        const auto before = requests;

        // A config ALTER retries the failed stream in place: Error -> Creating -> Ready.
        RequestConfigUpdate(env, info, 160);
        runtime.WaitFor("recreated stream", [&] { return streamReady; }, TDuration::Seconds(60));
        completed = 1;
        UNIT_ASSERT_VALUES_EQUAL(progress(), 25);
        UNIT_ASSERT_VALUES_EQUAL(requests, before + 1);
        completed = 4;
        UNIT_ASSERT_VALUES_EQUAL(progress(), 100);
        UNIT_ASSERT_VALUES_EQUAL(progress(), 100);
        UNIT_ASSERT_VALUES_EQUAL(requests, before + 2);
    }

    void ReplyDescribeTable(TTestActorRuntime& runtime, TEvYdbProxy::TEvDescribeTableRequest::TPtr& ev,
        const TString& stream, ui32 completed, TDuration delay = TDuration::Zero(),
        NYdb::EStatus status = NYdb::EStatus::SUCCESS)
    {
        Ydb::Table::DescribeTableResult table;
        if (stream) {
            auto& changefeed = *table.add_changefeeds();
            changefeed.set_name(stream);
            changefeed.set_state(completed == 4
                ? Ydb::Table::ChangefeedDescription::STATE_ENABLED
                : Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN);
            changefeed.mutable_initial_scan_progress()->set_parts_total(4);
            changefeed.mutable_initial_scan_progress()->set_parts_completed(completed);
        }
        auto* response = IEventHandle::New(
            ev->Sender,
            ev->GetRecipientRewrite(),
            NActors::NewEvent<TEvYdbProxy::TEvDescribeTableResponse>(
                NYdb::TStatus(status, {}),
                std::move(table),
                NYdb::NTable::TDescribeTableSettings()),
            0,
            ev->Cookie);
        if (delay) {
            runtime.Schedule(response, delay);
        } else {
            runtime.Send(response);
        }
        ev.Reset();
    }

    Y_UNIT_TEST_TWIN(SourceChangeInvalidatesFinalScanProgress, InFlight) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartPausedReplicationWithSourceStreams(env);
        const auto stream = DescribeReplication(env, info)->Get()->Record.GetTargets(0).GetSrcStreamName();
        UNIT_ASSERT(stream);
        ui32 requests = 0;
        bool sameSource = true;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableRequest>(
            [&](TEvYdbProxy::TEvDescribeTableRequest::TPtr& ev) {
                if (IsDescriberRequest(runtime, ev->Sender)) {
                    ++requests;
                    // The new source has no such changefeed.
                    ReplyDescribeTable(runtime, ev, sameSource ? stream : TString(), 4);
                }
            });
        auto progress = [&] {
            const auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
                env.GetSender(),
                TDuration::Seconds(10));
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.TargetsSize(), 1);
            const auto& target = result->Get()->Record.GetTargets(0);
            return target.HasInitialScanProgress() ? i32(target.GetInitialScanProgress()) : -1;
        };

        bool hold = InFlight;
        TAutoPtr<IEventHandle> held;
        auto holder = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (hold && ev->HasEvent() && dynamic_cast<TEvPrivate::TEvDescribeTargetsResult*>(ev->GetBase())) {
                held = ev.Release();
                hold = false;
            }
        });
        env.SendAsync(info.ControllerId, MakeStatsRequest(info));
        if (InFlight) {
            // The old source's answer is still on its way to the controller.
            runtime.WaitFor("describe result", [&] { return bool(held); }, TDuration::Seconds(30));
        } else {
            UNIT_ASSERT_VALUES_EQUAL(progress(), 100);
            env.SendAsync(info.ControllerId, MakeStatsRequest(info));
            UNIT_ASSERT_VALUES_EQUAL(progress(), 100);
        }
        UNIT_ASSERT_VALUES_EQUAL(requests, 1);

        sameSource = false;
        const auto altered = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId,
            MakeAlterReplicationRequest(info, 161, true));
        UNIT_ASSERT_VALUES_EQUAL(altered->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        if (InFlight) {
            runtime.Send(held.Release());
            UNIT_ASSERT_VALUES_EQUAL(progress(), 100);
        }

        i32 last = 100;
        for (ui32 i = 0; i < 50 && requests == 1; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            env.SendAsync(info.ControllerId, MakeStatsRequest(info));
            last = progress();
        }
        UNIT_ASSERT_VALUES_EQUAL(requests, 2);
        UNIT_ASSERT_VALUES_EQUAL(last, -1);
    }

    Y_UNIT_TEST(TimedOutRoundDoesNotStarveTargets) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        constexpr ui32 targets = 33;
        // One more target than the describer's in-flight cap; their periodic timers exceed the default limit.
        runtime.SetScheduledLimit(1'000'000);
        const auto info = StartPausedReplicationWithSourceStreams(env, targets);
        TVector<ui64> requests;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableRequest>(
            [&](TEvYdbProxy::TEvDescribeTableRequest::TPtr& ev) {
                if (IsDescriberRequest(runtime, ev->Sender)) {
                    // The source never answers: every round ends at its deadline.
                    requests.push_back(ev->Cookie);
                    ev.Reset();
                }
            });
        auto round = [&] {
            env.SendAsync(info.ControllerId, MakeStatsRequest(info));
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
                env.GetSender(),
                TDuration::Seconds(30)));
        };

        round();
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), targets - 1);
        const auto description = DescribeReplication(env, info);
        std::optional<ui64> missed;
        for (const auto& target : description->Get()->Record.GetTargets()) {
            if (!Count(requests, target.GetId())) {
                missed = target.GetId();
            }
        }
        UNIT_ASSERT(missed);

        round();
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 2 * (targets - 1));
        UNIT_ASSERT_VALUES_EQUAL(requests[targets - 1], *missed);
    }

    Y_UNIT_TEST(LateLastBatchDoesNotStarveTargets) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        constexpr ui32 targets = 33;
        runtime.SetScheduledLimit(1'000'000);
        const auto info = StartPausedReplicationWithSourceStreams(env, targets);
        TVector<ui64> requests;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableRequest>(
            [&](TEvYdbProxy::TEvDescribeTableRequest::TPtr& ev) {
                if (IsDescriberRequest(runtime, ev->Sender)) {
                    // Every answer takes 3 s: the request sent after the first batch misses the 5 s deadline.
                    requests.push_back(ev->Cookie);
                    ReplyDescribeTable(runtime, ev, TString(), 0, TDuration::Seconds(3));
                }
            });
        auto round = [&] {
            env.SendAsync(info.ControllerId, MakeStatsRequest(info));
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
                env.GetSender(),
                TDuration::Seconds(30)));
        };

        round();
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), targets);
        const auto late = requests.back();
        round();
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 2 * targets);
        UNIT_ASSERT_VALUES_EQUAL(requests[targets], late);
    }

    Y_UNIT_TEST(LateTimeoutDoesNotStarveTargets) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        constexpr ui32 targets = 33;
        runtime.SetScheduledLimit(1'000'000);
        const auto info = StartPausedReplicationWithSourceStreams(env, targets);
        TVector<ui64> requests;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableRequest>(
            [&](TEvYdbProxy::TEvDescribeTableRequest::TPtr& ev) {
                if (IsDescriberRequest(runtime, ev->Sender)) {
                    requests.push_back(ev->Cookie);
                    // The request sent after the first batch gets a deadline error before the describer's wakeup.
                    if (requests.size() == targets) {
                        ReplyDescribeTable(runtime, ev, TString(), 0, TDuration::Seconds(1), NYdb::EStatus::TIMEOUT);
                    } else {
                        ReplyDescribeTable(runtime, ev, TString(), 0, TDuration::Seconds(3));
                    }
                }
            });
        auto round = [&] {
            env.SendAsync(info.ControllerId, MakeStatsRequest(info));
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
                env.GetSender(),
                TDuration::Seconds(30)));
        };

        round();
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), targets);
        const auto late = requests.back();
        round();
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 2 * targets);
        UNIT_ASSERT_VALUES_EQUAL(requests[targets], late);
    }

    class TDescribeTargetsResultGate: public TDecorator {
    public:
        static constexpr ui64 Blocked = 26;
        static constexpr ui64 Release = 27;
        // Released + number of describer results that arrived while the first one was held.
        static constexpr ui64 Released = 1000;
        static constexpr ui64 Query = 28;
        // Counted + number of describer results that arrived after the release.
        static constexpr ui64 Counted = 2000;

        TDescribeTargetsResultGate(THolder<IActor> actor, TActorId notify)
            : TDecorator(std::move(actor))
            , Notify(notify)
        {}

        bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
            if (!Used && ev->GetTypeRewrite() == TEvPrivate::TEvDescribeTargetsResult::EventType) {
                Used = true;
                Pending = std::move(ev);
                ctx.Send(IEventHandle::New(Notify, Pending->Sender, NActors::NewEvent<TEvents::TEvWakeup>(Blocked)));
                return false;
            }
            if (ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType && ev->Get<TEvents::TEvWakeup>()->Tag == Release) {
                ctx.Send(IEventHandle::New(Notify, Pending->Sender, NActors::NewEvent<TEvents::TEvWakeup>(Released + SeenWhileHeld)));
                ctx.Send(Pending.Release());
                return false;
            }
            if (ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType && ev->Get<TEvents::TEvWakeup>()->Tag == Query) {
                ctx.Send(Notify, NActors::NewEvent<TEvents::TEvWakeup>(Counted + SeenAfterRelease));
                return false;
            }
            if (Used && ev->GetTypeRewrite() == TEvPrivate::TEvDescribeTargetsResult::EventType) {
                ++(Pending ? SeenWhileHeld : SeenAfterRelease);
            }
            return true;
        }

    private:
        const TActorId Notify;
        bool Used = false;
        ui64 SeenWhileHeld = 0;
        ui64 SeenAfterRelease = 0;
        TAutoPtr<IEventHandle> Pending;
    };

    Y_UNIT_TEST(NewTargetWaitsForRunningDescriber) {
        TIndexBuildTestEnv env;
        auto& runtime = env.GetRuntime();
        const auto gate = InstallControllerGate(env, env.Info.ControllerId, [](THolder<IActor> actor, TActorId notify) {
            return new TDescribeTargetsResultGate(std::move(actor), notify);
        });
        env.SendAsync(env.Info.ControllerId, MakeStatsRequest(env.Info));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TDescribeTargetsResultGate::Blocked);

        // The first describer has not answered yet, and it does not cover the index target.
        env.StartIndexBuild();
        env.SendAsync(env.Info.ControllerId, MakeStatsRequest(env.Info));
        // Longer than a describer's deadline: a second concurrent describer would have answered by now.
        Sleep(TDuration::Seconds(6));
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TDescribeTargetsResultGate::Release));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TDescribeTargetsResultGate::Released);

        for (ui32 i = 0; i < 2; ++i) {
            const auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(
                env.GetSender(),
                TDuration::Seconds(30));
            UNIT_ASSERT(result);
            UNIT_ASSERT(result->Get()->Record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.TargetsSize(), 2);
        }
        // The queued caller's deadline passed while it waited: it gets the finished round's stats, not a new round.
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TDescribeTargetsResultGate::Query));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TDescribeTargetsResultGate::Counted + 1); // the released result itself
    }
    class TQueuedStatsGate: public TDecorator {
    public:
        static constexpr ui64 Blocked = 41;
        static constexpr ui64 Hold = 42;
        static constexpr ui64 Held = 43;
        static constexpr ui64 Release = 44;
        static constexpr ui64 Proxy = 45;
        // Hold the next describer result too, until ReleaseResult.
        static constexpr ui64 HoldResult = 46;
        static constexpr ui64 ReleaseResult = 47;
        static constexpr ui64 Executor = 48;

        TQueuedStatsGate(THolder<IActor> actor, TActorId notify, TPathId pathId)
            : TDecorator(std::move(actor))
            , Notify(notify)
            , PathId(pathId)
        {}

        bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
            const auto type = ev->GetTypeRewrite();
            // The released first result passes the gate again.
            if (type == TEvPrivate::TEvDescribeTargetsResult::EventType
                && (!Used || (HoldingResult && ev->Sender != FirstDescriber)))
            {
                if (!Used) {
                    FirstDescriber = ev->Sender;
                }
                (Used ? Later : Pending) = std::move(ev);
                HoldingResult = !Used && HoldingResult;
                Used = true;
                ctx.Send(Notify, NActors::NewEvent<TEvents::TEvWakeup>(Blocked));
                return false;
            }
            if (Holding && (type == TEvController::TEvDescribeReplication::EventType
                || type == TEvService::TEvHeartbeat::EventType))
            {
                (type == TEvService::TEvHeartbeat::EventType ? Heartbeat : Fresh) = std::move(ev);
                if (Heartbeat && Fresh) {
                    ctx.Send(Notify, NActors::NewEvent<TEvents::TEvWakeup>(Held));
                }
                return false;
            }
            if (type != TEvents::TEvWakeup::EventType) {
                return true;
            }
            switch (ev->Get<TEvents::TEvWakeup>()->Tag) {
            case Hold:
                Holding = true;
                return false;
            case Release:
                // The heartbeat's commit makes the executor complete the result and the fresh request together.
                Holding = false;
                for (auto* held : {&Heartbeat, &Pending, &Fresh}) {
                    if (*held) {
                        ctx.Send(held->Release());
                    }
                }
                return false;
            case Proxy: {
                const auto replication = dynamic_cast<TController&>(*Actor).Find(PathId);
                ctx.Send(IEventHandle::New(Notify, replication->GetYdbProxy(), NActors::NewEvent<TEvents::TEvWakeup>(Proxy)));
                return false;
            }
            case HoldResult:
                HoldingResult = true;
                return false;
            case ReleaseResult:
                ctx.Send(Later.Release());
                return false;
            case Executor:
                ctx.Send(IEventHandle::New(Notify, dynamic_cast<TController&>(*Actor).ExecutorID(),
                    NActors::NewEvent<TEvents::TEvWakeup>(Executor)));
                return false;
            default:
                return true;
            }
        }

    private:
        const TActorId Notify;
        const TPathId PathId;
        bool Used = false;
        bool Holding = false;
        bool HoldingResult = false;
        TActorId FirstDescriber;
        TAutoPtr<IEventHandle> Pending;
        TAutoPtr<IEventHandle> Later;
        TAutoPtr<IEventHandle> Heartbeat;
        TAutoPtr<IEventHandle> Fresh;
    };

    class TSourceProxyGate: public TDecorator {
    public:
        // Answer the next describe with 1/4 of the initial scan done.
        static constexpr ui64 Partial = 51;
        static constexpr ui64 Pass = 52;
        // The source never answers.
        static constexpr ui64 Mute = 53;
        static constexpr ui64 Done = 54;
        // The source answers with an error.
        static constexpr ui64 Fail = 55;

        TSourceProxyGate(THolder<IActor> actor, TActorId notify, TString stream)
            : TDecorator(std::move(actor))
            , Notify(notify)
            , Stream(std::move(stream))
        {}

        bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
            if (ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType) {
                const auto tag = ev->Get<TEvents::TEvWakeup>()->Tag;
                if (!EqualToOneOf(tag, Partial, Pass, Mute, Fail)) {
                    return true;
                }
                Mode = tag;
                ctx.Send(Notify, NActors::NewEvent<TEvents::TEvWakeup>(Done));
                return false;
            }
            if (Mode == Pass || ev->GetTypeRewrite() != TEvYdbProxy::TEvDescribeTableRequest::EventType) {
                return true;
            }
            if (Mode == Partial) {
                Mode = Pass;
                Ydb::Table::DescribeTableResult table;
                auto& changefeed = *table.add_changefeeds();
                changefeed.set_name(Stream);
                changefeed.set_state(Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN);
                changefeed.mutable_initial_scan_progress()->set_parts_total(4);
                changefeed.mutable_initial_scan_progress()->set_parts_completed(1);
                ctx.Send(IEventHandle::New(ev->Sender, ev->GetRecipientRewrite(),
                    NActors::NewEvent<TEvYdbProxy::TEvDescribeTableResponse>(
                        NYdb::TStatus(NYdb::EStatus::SUCCESS, {}),
                        std::move(table),
                        NYdb::NTable::TDescribeTableSettings()),
                    0, ev->Cookie));
            } else if (Mode == Fail) {
                ctx.Send(IEventHandle::New(ev->Sender, ev->GetRecipientRewrite(),
                    NActors::NewEvent<TEvYdbProxy::TEvDescribeTableResponse>(
                        NYdb::TStatus(NYdb::EStatus::UNAVAILABLE, {}),
                        Ydb::Table::DescribeTableResult(),
                        NYdb::NTable::TDescribeTableSettings()),
                    0, ev->Cookie));
            }
            return false;
        }

    private:
        const TActorId Notify;
        const TString Stream;
        ui64 Mode = Pass;
    };

    // Holds the tablet's commit results: read-only transactions complete after the commits before them.
    class TCommitGate: public TDecorator {
    public:
        static constexpr ui64 Hold = 61;
        static constexpr ui64 Held = 62;
        static constexpr ui64 ReleaseFirst = 63;
        static constexpr ui64 ReleaseAll = 64;

        TCommitGate(THolder<IActor> actor, TActorId notify)
            : TDecorator(std::move(actor))
            , Notify(notify)
        {}

        // The executor keeps its identity; registering it again would reset its state.
        void Registered(TActorSystem*, const TActorId&) override {
        }

        bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
            if (Holding && ev->GetTypeRewrite() == TEvTablet::TEvCommitResult::EventType) {
                // A released commit result passes the gate again.
                if (Passing) {
                    --Passing;
                    return true;
                }
                Pending.push_back(std::move(ev));
                ctx.Send(Notify, NActors::NewEvent<TEvents::TEvWakeup>(Held));
                return false;
            }
            if (ev->GetTypeRewrite() != TEvents::TEvWakeup::EventType) {
                return true;
            }
            switch (ev->Get<TEvents::TEvWakeup>()->Tag) {
            case Hold:
                Holding = true;
                return false;
            case ReleaseFirst:
                ++Passing;
                ctx.Send(Pending.front().Release());
                Pending.erase(Pending.begin());
                return false;
            case ReleaseAll:
                Holding = false;
                for (auto& held : Pending) {
                    ctx.Send(held.Release());
                }
                Pending.clear();
                return false;
            default:
                return true;
            }
        }

    private:
        const TActorId Notify;
        bool Holding = false;
        ui32 Passing = 0;
        TVector<TAutoPtr<IEventHandle>> Pending;
    };

    // A queued caller keeps its deadline and the stats of its first round, also when its replay joins a round
    // a fresh caller started.
    Y_UNIT_TEST_TWIN(QueuedCallerKeepsDeadlineAndStats, FreshCallerFirst) {
        TIndexBuildTestEnv env;
        auto& runtime = env.GetRuntime();
        const auto description = DescribeReplication(env, env.Info);
        UNIT_ASSERT_VALUES_EQUAL(description->Get()->Record.TargetsSize(), 1);
        const ui64 table = description->Get()->Record.GetTargets(0).GetId();
        const TString stream = description->Get()->Record.GetTargets(0).GetSrcStreamName();
        UNIT_ASSERT(stream);
        auto expect = [&](ui64 tag) {
            UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag, tag);
        };

        const auto controller = InstallControllerGate(env, env.Info.ControllerId,
            [pathId = env.Info.PathId](THolder<IActor> actor, TActorId notify) {
                return new TQueuedStatsGate(std::move(actor), notify, pathId);
            });
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TQueuedStatsGate::Proxy));
        const auto found = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(found->Get()->Tag, TQueuedStatsGate::Proxy);
        const auto proxy = InstallActorGate(env, found->Sender, [stream](THolder<IActor> actor, TActorId notify) {
            return new TSourceProxyGate(std::move(actor), notify, stream);
        });
        auto setSource = [&](ui64 mode) {
            env.SendAsync(proxy, NActors::NewEvent<TEvents::TEvWakeup>(mode));
            expect(TSourceProxyGate::Done);
        };

        // The first round sees the table's scan at 25%; its result is held.
        setSource(TSourceProxyGate::Partial);
        env.SendAsync(controller, MakeStatsRequest(env.Info));
        expect(TQueuedStatsGate::Blocked);
        setSource(TSourceProxyGate::Pass);
        env.StartIndexBuild();
        setSource(TSourceProxyGate::Mute);

        // The running round does not cover the index target: this caller is queued.
        const auto queued = runtime.AllocateEdgeActor();
        const auto fresh = runtime.AllocateEdgeActor();
        const auto start = TInstant::Now();
        runtime.Send(new IEventHandle(controller, queued, MakeStatsRequest(env.Info).Release()));
        Sleep(TDuration::MilliSeconds(2500));
        if (FreshCallerFirst) {
            // A fresh caller starts the next round, with a later deadline, before the queued caller is replayed.
            env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TQueuedStatsGate::Hold));
            auto heartbeat = MakeHolder<TEvService::TEvHeartbeat>();
            env.Base.Serialize(*heartbeat->Record.MutableWorker());
            TRowVersion(1, 0).ToProto(heartbeat->Record.MutableVersion());
            env.SendAsync(controller, heartbeat.Release());
            runtime.Send(new IEventHandle(controller, fresh, MakeStatsRequest(env.Info).Release()));
            expect(TQueuedStatsGate::Held);
        }
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TQueuedStatsGate::Release));

        const auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(queued);
        const auto elapsed = TInstant::Now() - start;
        UNIT_ASSERT_C(elapsed < TDuration::MilliSeconds(6500), "queued caller waited " << elapsed);
        const auto& record = result->Get()->Record;
        UNIT_ASSERT(record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(record.TargetsSize(), 2);
        for (const auto& target : record.GetTargets()) {
            UNIT_ASSERT_VALUES_EQUAL(target.HasInitialScanProgress(), target.GetId() == table);
            if (target.GetId() == table) {
                UNIT_ASSERT_VALUES_EQUAL(target.GetInitialScanProgress(), 25);
            }
        }

        if (FreshCallerFirst) {
            // The fresh caller's round got no reply: the queued caller's earlier stats are not its own.
            const auto freshResult = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(fresh);
            const auto& record = freshResult->Get()->Record;
            UNIT_ASSERT(record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(record.TargetsSize(), 2);
            for (const auto& target : record.GetTargets()) {
                UNIT_ASSERT_C(!target.HasInitialScanProgress(), "target " << target.GetId());
            }
        }
    }

    // A replay joins a round whose describer has exited, before the controller processes its result:
    // the replayed caller still gets its earlier stats.
    Y_UNIT_TEST(ReplayJoinsExitedDescriber) {
        TIndexBuildTestEnv env;
        auto& runtime = env.GetRuntime();
        const auto description = DescribeReplication(env, env.Info);
        UNIT_ASSERT_VALUES_EQUAL(description->Get()->Record.TargetsSize(), 1);
        const ui64 table = description->Get()->Record.GetTargets(0).GetId();
        const TString stream = description->Get()->Record.GetTargets(0).GetSrcStreamName();
        UNIT_ASSERT(stream);
        auto expect = [&](ui64 tag) {
            UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag, tag);
        };

        const auto controller = InstallControllerGate(env, env.Info.ControllerId,
            [pathId = env.Info.PathId](THolder<IActor> actor, TActorId notify) {
                return new TQueuedStatsGate(std::move(actor), notify, pathId);
            });
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TQueuedStatsGate::Proxy));
        const auto found = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(found->Get()->Tag, TQueuedStatsGate::Proxy);
        const auto proxy = InstallActorGate(env, found->Sender, [stream](THolder<IActor> actor, TActorId notify) {
            return new TSourceProxyGate(std::move(actor), notify, stream);
        });
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TQueuedStatsGate::Executor));
        const auto executorFound = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(executorFound->Get()->Tag, TQueuedStatsGate::Executor);
        const auto executor = InstallActorGate(env, executorFound->Sender, [](THolder<IActor> actor, TActorId notify) {
            return new TCommitGate(std::move(actor), notify);
        });
        auto setSource = [&](ui64 mode) {
            env.SendAsync(proxy, NActors::NewEvent<TEvents::TEvWakeup>(mode));
            expect(TSourceProxyGate::Done);
        };
        auto heartbeat = [&](ui64 step) {
            auto ev = MakeHolder<TEvService::TEvHeartbeat>();
            env.Base.Serialize(*ev->Record.MutableWorker());
            TRowVersion(step, 0).ToProto(ev->Record.MutableVersion());
            env.SendAsync(controller, ev.Release());
        };

        // The first round sees the table's scan at 25%; its result is held.
        setSource(TSourceProxyGate::Partial);
        env.SendAsync(controller, MakeStatsRequest(env.Info));
        expect(TQueuedStatsGate::Blocked);
        setSource(TSourceProxyGate::Pass);
        env.StartIndexBuild();
        setSource(TSourceProxyGate::Fail);

        // Queued behind the first round, which does not cover the index target.
        const auto queued = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(controller, queued, MakeStatsRequest(env.Info).Release()));
        // A fresh caller completes with the first round's result and starts the next round first.
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TQueuedStatsGate::Hold));
        heartbeat(1);
        const auto fresh = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(controller, fresh, MakeStatsRequest(env.Info).Release()));
        expect(TQueuedStatsGate::Held);
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TQueuedStatsGate::HoldResult));
        env.SendAsync(executor, NActors::NewEvent<TEvents::TEvWakeup>(TCommitGate::Hold));
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TQueuedStatsGate::Release));
        expect(TCommitGate::Held);
        // The replay completes after the next commit, which is held until the next round's describer exits.
        heartbeat(2);
        env.SendAsync(executor, NActors::NewEvent<TEvents::TEvWakeup>(TCommitGate::ReleaseFirst));
        for (bool blocked = false; !blocked;) {
            const auto tag = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag;
            UNIT_ASSERT_C(EqualToOneOf(tag, TCommitGate::Held, TQueuedStatsGate::Blocked), tag);
            blocked = tag == TQueuedStatsGate::Blocked;
        }
        env.SendAsync(executor, NActors::NewEvent<TEvents::TEvWakeup>(TCommitGate::ReleaseAll));
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TQueuedStatsGate::ReleaseResult));

        const auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(queued);
        const auto& record = result->Get()->Record;
        UNIT_ASSERT(record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(record.TargetsSize(), 2);
        for (const auto& target : record.GetTargets()) {
            UNIT_ASSERT_VALUES_EQUAL(target.HasInitialScanProgress(), target.GetId() == table);
            if (target.GetId() == table) {
                UNIT_ASSERT_VALUES_EQUAL(target.GetInitialScanProgress(), 25);
            }
        }
    }
}

Y_UNIT_TEST_SUITE(TargetDiscoveryResults) {
    class TDiscoveryResultGate {
        TTestEnv& Env;
        bool Capture = true;
        TTestActorRuntime::TEventObserverHolder Observer;

    public:
        TVector<TAutoPtr<IEventHandle>> Pending;
        THashSet<ui64> ReadyStreams;

        explicit TDiscoveryResultGate(TTestEnv& env)
            : Env(env)
            , Observer(env.GetRuntime().AddObserver([this](IEventHandle::TPtr& ev) {
                if (!ev->HasEvent()) {
                    return;
                }
                if (Capture && dynamic_cast<TEvPrivate::TEvDiscoveryTargetsResult*>(ev->GetBase())) {
                    // Hold replies produced by actual controller-owned actors.
                    Pending.push_back(std::move(ev));
                    return;
                }

                const auto* result = dynamic_cast<TEvPrivate::TEvCreateStreamResult*>(ev->GetBase());
                if (!result) {
                    return;
                }
                UNIT_ASSERT_C(result->IsSuccess(), result->Status.GetIssues().ToString());
                ReadyStreams.insert(result->TargetId);
            }))
        {}

        void Wait(ui32 count) {
            // Discovery uses SDK callbacks that progress in wall time. Let the
            // test runner bound the wait instead of a simulated-time deadline.
            Env.GetRuntime().WaitFor(
                "target discoverer reply",
                [&] { return Pending.size() >= count; });
        }

        auto Deliver(const TReplicationTestInfo& info, ui32 index, bool success = true, bool empty = false) {
            const auto& original = Pending.at(index);
            const auto* result = original->Get<TEvPrivate::TEvDiscoveryTargetsResult>();
            THolder<TEvPrivate::TEvDiscoveryTargetsResult> reply;
            if (success) {
                auto toAdd = empty ? TVector<TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry>() : result->ToAdd;
                reply = THolder(NActors::NewEvent<TEvPrivate::TEvDiscoveryTargetsResult>(
                    result->ReplicationId,
                    std::move(toAdd),
                    TVector<ui64>()));
            } else {
                TVector<TEvPrivate::TEvDiscoveryTargetsResult::TFailedEntry> failed;
                failed.emplace_back("/Root/table1", NYdb::TStatus(NYdb::EStatus::SCHEME_ERROR, {}));
                reply = THolder(NActors::NewEvent<TEvPrivate::TEvDiscoveryTargetsResult>(result->ReplicationId, std::move(failed)));
            }
            Capture = false;
            auto& runtime = Env.GetRuntime();
            runtime.Send(IEventHandle::New(ResolveTablet(runtime, info.ControllerId), original->Sender, reply.Release()));
            auto description = DescribeReplication(Env, info);
            Capture = true;
            return description;
        }
    };

    void AssertTargetCount(TTestEnv& env, const TReplicationTestInfo& info, ui32 expected) {
        const auto description = DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(description->Get()->Record.TargetsSize(), expected);
        UNIT_ASSERT(!description->Get()->Record.GetState().HasError());
    }

    void AssertPersistedCounts(TTestEnv& env, const TReplicationTestInfo& info, ui32 expected) {
        for (const auto* table : {"Targets", "SrcStreams"}) {
            const auto* targetId = TStringBuf(table) == "Targets" ? "Id" : "TargetId";
            const auto query = Sprintf(
                R"((
                (let range '('('ReplicationId (Uint64 '1) (Uint64 '1)) '('%s (Null) (Void))))
                (return (AsList (SetResult 'Rows (SelectRange '%s range '('ReplicationId) '())))))
            )",
                targetId,
                table);
            const auto result = ReadControllerQuery(env.GetRuntime(), info.ControllerId, query);
            UNIT_ASSERT_VALUES_EQUAL_C(
                result.GetValue().GetStruct(0).GetOptional().GetStruct(0).ListSize(),
                expected,
                table << ": " << result.DebugString());
        }
    }

    Y_UNIT_TEST_TWIN(ReplacedDiscovery, NewFirst) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().ReplicationConfig.SetInitialScan(false);
        CreateSourceTable(env, "bootstrap");
        TDiscoveryResultGate gate(env);
        const auto info = StartReplication(env);
        gate.Wait(1);
        AssertTargetCount(env, info, 0);

        auto update = MakeAlterReplicationRequest(info, 150);
        update->Record.MutableConfig()->MutableSrcConnectionParams()->MutableOAuthToken()->SetToken("");
        update->Record.MutableSwitchState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(
            env.Send<TEvController::TEvAlterReplicationResult>(
                info.ControllerId,
                std::move(update))->Get()->Record.GetStatus(),
            NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        gate.Wait(2);
        UNIT_ASSERT(gate.Pending[0]->Sender != gate.Pending[1]->Sender);

        if constexpr (NewFirst) {
            gate.Deliver(info, 1);
        }
        // Obsolete success/failure and repeated successes must never append
        // another target or fail the replacement, whichever reply arrives first.
        gate.Deliver(info, 0);
        gate.Deliver(info, 0, false);
        gate.Deliver(info, 0);
        AssertTargetCount(env, info, NewFirst ? 1 : 0);
        if constexpr (!NewFirst) {
            gate.Deliver(info, 1);
        }
        gate.Deliver(info, 1);
        gate.Deliver(info, 1, false);
        AssertTargetCount(env, info, 1);
        // Stream creation also waits for SDK callbacks outside simulated time.
        runtime.WaitFor("source stream setup", [&] { return gate.ReadyStreams.size() == 1; });
        AssertPersistedCounts(env, info, 1);
        UNIT_ASSERT(ReadStreamSchemaChanges(env, info.ControllerId, TWorkerId(1, 1, 0)).has_value());

        auto client = CreateTableClient(env);
        auto session = env.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        const auto table = env.RunCall([&] { return session.DescribeTable("/Root/table1").GetValueSync(); });
        UNIT_ASSERT_C(table.IsSuccess(), table.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(table.GetTableDescription().GetChangefeedDescriptions().size(), 1);

        RestartController(env, info.ControllerId);
        gate.Deliver(info, 0);
        gate.Deliver(info, 1);
        gate.Deliver(info, 1, false);
        AssertTargetCount(env, info, 1);
        AssertPersistedCounts(env, info, 1);
        UNIT_ASSERT_VALUES_EQUAL(DescribeReplication(env, info)->Get()->Record.GetTargets(0).GetId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(gate.Pending.size(), 2);
    }

    Y_UNIT_TEST(CurrentFailureAndRetry) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        env.GetRuntime().GetAppData().ReplicationConfig.SetInitialScan(false);
        CreateSourceTable(env, "bootstrap");
        TDiscoveryResultGate gate(env);
        const auto info = StartReplication(env);
        gate.Wait(1);
        UNIT_ASSERT(gate.Deliver(info, 0, false)->Get()->Record.GetState().HasError());
        gate.Deliver(info, 0);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());
        RequestPause(env, info, 151);
        gate.Wait(2);
        gate.Deliver(info, 0, false);
        gate.Deliver(info, 1);
        AssertTargetCount(env, info, 1);
        WaitForPaused(env, info);
    }

    Y_UNIT_TEST(EmptyDiscoveryIsConsumed) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        env.GetRuntime().GetAppData().ReplicationConfig.SetInitialScan(false);
        CreateSourceTable(env, "bootstrap");
        TDiscoveryResultGate gate(env);
        const auto info = StartReplication(env);
        gate.Wait(1);
        gate.Deliver(info, 0, true, true);
        gate.Deliver(info, 0);
        gate.Deliver(info, 0, false);
        AssertTargetCount(env, info, 0);
        AssertPersistedCounts(env, info, 0);
        env.GetRuntime().SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(gate.Pending.size(), 1);
        // An explicit retry can still start a fresh discovery after an empty result.
        RequestPause(env, info, 152);
        gate.Wait(2);
        gate.Deliver(info, 1);
        AssertTargetCount(env, info, 1);
    }

    Y_UNIT_TEST_TWIN(TerminalStateIgnoresDiscovery, Drop) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().ReplicationConfig.SetInitialScan(false);
        CreateSourceTable(env, "bootstrap");
        TDiscoveryResultGate gate(env);
        const auto info = StartReplication(env);
        gate.Wait(1);
        TAutoPtr<IEventHandle> dropCompletion;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->HasEvent() && dynamic_cast<TEvPrivate::TEvDropReplication*>(ev->GetBase())) {
                dropCompletion = std::move(ev);
            }
        });
        if constexpr (Drop) {
            auto request = MakeHolder<TEvController::TEvDropReplication>();
            info.PathId.ToProto(request->Record.MutablePathId());
            request->Record.MutableOperationId()->SetTxId(153);
            env.SendAsync(info.ControllerId, std::move(request));
            runtime.WaitFor("pending replication removal", [&] { return bool(dropCompletion); }, TDuration::Seconds(30));
        } else {
            UNIT_ASSERT_VALUES_EQUAL(
                env.Send<TEvController::TEvAlterReplicationResult>(
                    info.ControllerId,
                    MakeDoneRequest(info, 153))->Get()->Record.GetStatus(),
                NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        }
        gate.Deliver(info, 0);
        gate.Deliver(info, 0, false);
        AssertTargetCount(env, info, 0);
        AssertPersistedCounts(env, info, 0);
        if constexpr (Drop) {
            observer.Remove();
            runtime.Send(dropCompletion.Release());
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvController::TEvDropReplicationResult>(
                env.GetSender())->Get()->Record.GetStatus() == NKikimrReplication::TEvDropReplicationResult::SUCCESS);
            gate.Deliver(info, 0);
            gate.Deliver(info, 0, false);
            AssertPersistedCounts(env, info, 0);
        } else {
            UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasDone());
            RestartController(env, info.ControllerId);
            gate.Deliver(info, 0);
            gate.Deliver(info, 0, false);
            UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasDone());
            AssertPersistedCounts(env, info, 0);
        }
    }
}

Y_UNIT_TEST_SUITE(CredentialResolution) {
    using NTestSuiteStatsDescription::StartPausedReplicationWithSourceStreams;

    class TCredentialResultGate {
        TTestEnv& Env;
        TActorId Delivering;
        TTestActorRuntime::TEventObserverHolder Observer;

        bool CompleteSecretLookup(IEventHandle::TPtr& ev) {
            if (ev->GetTypeRewrite() != TEvTxProxySchemeCache::EvNavigateKeySet) {
                return false;
            }
            auto& runtime = Env.GetRuntime();
            const auto activity = runtime.FindActor(ev->Sender)->GetActivityType();
            if (activity != NKikimrServices::TActivity::REPLICATION_CONTROLLER_SECRET_RESOLVER) {
                return false;
            }

            auto request = ev->Get<TEvTxProxySchemeCache::TEvNavigateKeySet>()->Request;
            request->ResultSet.front().Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
            request->ResultSet.front().SecurityObject = nullptr;
            auto* response = NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(request);
            runtime.Send(IEventHandle::New(ev->Sender, ev->GetRecipientRewrite(), response));
            ev.Reset();
            return true;
        }

        bool CompleteResourceIdLookup(IEventHandle::TPtr& ev) {
            if (ev->GetTypeRewrite() != TEvYdbProxy::EvDescribeTableRequest) {
                return false;
            }
            auto& runtime = Env.GetRuntime();
            const auto activity = runtime.FindActor(ev->Sender)->GetActivityType();
            if (activity != NKikimrServices::TActivity::REPLICATION_CONTROLLER_RESOURCE_ID_RESOLVER) {
                return false;
            }

            auto* response = NActors::NewEvent<TEvYdbProxy::TEvDescribeTableResponse>(
                NYdb::TStatus(NYdb::EStatus::BAD_REQUEST, {}),
                Ydb::Table::DescribeTableResult(),
                NYdb::NTable::TDescribeTableSettings());
            runtime.Send(IEventHandle::New(ev->Sender, ev->GetRecipientRewrite(), response));
            ev.Reset();
            return true;
        }

    public:
        TVector<TAutoPtr<IEventHandle>> Pending;

        explicit TCredentialResultGate(TTestEnv& env)
            : Env(env)
            , Observer(env.GetRuntime().AddObserver([this](IEventHandle::TPtr& ev) {
                // Keep the resolver actors real, but complete their external
                // lookups deterministically and hold the actual replies.
                if (CompleteSecretLookup(ev) || CompleteResourceIdLookup(ev)) {
                    return;
                }
                if (ev->Sender == Delivering || !ev->HasEvent()) {
                    return;
                }

                if (dynamic_cast<TEvPrivate::TEvResolveSecretResult*>(ev->GetBase())
                    || dynamic_cast<TEvPrivate::TEvResolveResourceIdResult*>(ev->GetBase()))
                {
                    Pending.push_back(std::move(ev));
                }
            }))
        {}

        void Wait(ui32 count) {
            Env.GetRuntime().WaitFor(
                "credential resolver reply",
                [&] { return Pending.size() >= count; },
                TDuration::Seconds(30));
        }

        auto Deliver(const TReplicationTestInfo& info, ui32 index, bool success, const TString& value = "root@builtin") {
            const auto& original = Pending.at(index);
            THolder<IEventBase> result;
            if (dynamic_cast<TEvPrivate::TEvResolveSecretResult*>(original->GetBase())) {
                result.Reset(success
                    ? NActors::NewEvent<TEvPrivate::TEvResolveSecretResult>(1, value)
                    : NActors::NewEvent<TEvPrivate::TEvResolveSecretResult>(1, false, "late secret failure"));
            } else {
                result.Reset(success
                    ? NActors::NewEvent<TEvPrivate::TEvResolveResourceIdResult>(1, value)
                    : NActors::NewEvent<TEvPrivate::TEvResolveResourceIdResult>(1, false, "late resource id failure"));
            }
            // A secret reply can start resource discovery before DescribeReplication
            // returns. Let only the injected resolver's reply through.
            Delivering = original->Sender;
            auto& runtime = Env.GetRuntime();
            runtime.Send(IEventHandle::New(
                ResolveTablet(runtime, info.ControllerId),
                original->Sender,
                result.Release(),
                0,
                original->Cookie));
            auto description = DescribeReplication(Env, info);
            Delivering = {};
            return description;
        }
    };

    auto MakeResolutionRequest(
            const TReplicationTestInfo& info,
            ui64 txId,
            bool resourceId,
            const TString& name = "first-secret")
    {
        auto request = MakeAlterReplicationRequest(info, txId);
        auto& params = *request->Record.MutableConfig()->MutableSrcConnectionParams();
        if (resourceId) {
            params.MutableIamCredentials()->SetServiceAccountId(name);
            params.MutableIamCredentials()->MutableInitialToken()->SetToken(name);
        } else {
            params.MutableOAuthToken()->ClearToken();
            params.MutableOAuthToken()->SetTokenSecretName(name);
        }
        return request;
    }

    void Alter(
            TTestEnv& env,
            const TReplicationTestInfo& info,
            THolder<TEvController::TEvAlterReplication> request)
    {
        const auto result = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
    }

    Y_UNIT_TEST_TWIN(AlterOAuthToIamResetsProxy, Deferred) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartReplication(env);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        const auto schema = MakeSchemaChange();
        if constexpr (Deferred) {
            env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema));
            runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema, true));
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())->Get()->Record.GetApplied());
        }
        RequestPause(env, info, 140);
        if constexpr (!Deferred) {
            runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
            SendWorkerStopped(env, info.ControllerId, worker);
            WaitForPaused(env, info);
        }

        // Identify the actual OAuth proxy via a source stats request.
        TActorId proxy;
        bool stopped = false;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->GetTypeRewrite() == TEvYdbProxy::EvDescribeTableRequest
                && runtime.FindActor(ev->Sender)->GetActivityType() == NKikimrServices::TActivity::REPLICATION_CONTROLLER_TARGET_DESCRIBER)
            {
                proxy = ev->GetRecipientRewrite();
            }
            if (ev->GetTypeRewrite() == TEvents::TEvPoison::EventType && ev->GetRecipientRewrite() == proxy) {
                stopped = true;
            }
        });
        NTestSuiteStatsDescription::DescribeStats(env, info, TDuration::Seconds(10));
        UNIT_ASSERT(proxy);
        TCredentialResultGate credentials(env);
        auto update = MakeAlterReplicationRequest(info, 141);
        auto& iam = *update->Record.MutableConfig()->MutableSrcConnectionParams()->MutableIamCredentials();
        iam.SetServiceAccountId("account");
        iam.MutableInitialToken()->SetTokenSecretName("/Root/initial");
        Alter(env, info, std::move(update));
        const auto description = DescribeReplication(env, info);
        const auto& params = description->Get()->Record.GetConnectionParams();
        UNIT_ASSERT_VALUES_EQUAL(params.GetIamCredentials().GetServiceAccountId(), "account");
        UNIT_ASSERT_VALUES_EQUAL(params.GetIamCredentials().GetInitialToken().GetTokenSecretName(), "/Root/initial");
        if constexpr (Deferred) {
            UNIT_ASSERT(!stopped);
            UNIT_ASSERT(credentials.Pending.empty());
            env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema, false, true));
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())->Get()->Record.GetCompleted());
        }
        credentials.Wait(1);
        UNIT_ASSERT(stopped);
        UNIT_ASSERT(dynamic_cast<TEvPrivate::TEvResolveSecretResult*>(credentials.Pending[0]->GetBase()));
        const auto resolved = credentials.Deliver(info, 0, true);
        UNIT_ASSERT(!resolved->Get()->Record.GetConnectionParams().GetIamCredentials().GetInitialToken().HasToken());
        credentials.Wait(2);
        UNIT_ASSERT(dynamic_cast<TEvPrivate::TEvResolveResourceIdResult*>(credentials.Pending[1]->GetBase()));
    }

    TString ExpectedDescription(const NKikimrReplication::TReplicationConfig& config) {
        auto params = config.GetSrcConnectionParams();
        if (params.HasIamCredentials()) {
            params.MutableIamCredentials()->MutableInitialToken()->ClearToken();
        }
        if (params.HasStaticCredentials()) {
            params.MutableStaticCredentials()->ClearPassword();
        }
        return params.SerializeAsString();
    }

    Y_UNIT_TEST_TWIN(LateResultsDuringAndAfterDone, ResourceId) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartPausedReplicationWithSourceStreams(env);
        TCredentialResultGate credentials(env);
        auto update = MakeResolutionRequest(info, 130, ResourceId);
        const auto config = update->Record.GetConfig();
        Alter(env, info, std::move(update));
        credentials.Wait(1);

        TAutoPtr<IEventHandle> destinationResult;
        bool holdDestination = true;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (holdDestination && ev->HasEvent() && dynamic_cast<TEvPrivate::TEvAlterDstResult*>(ev->GetBase())) {
                destinationResult = std::move(ev);
            }
        });
        auto done = MakeDoneRequest(info, 131);
        done->Record.MutableConfig()->CopyFrom(config);
        Alter(env, info, std::move(done));
        runtime.WaitFor("pending destination cleanup", [&] { return bool(destinationResult); }, TDuration::Seconds(30));

        const auto check = [&](bool done) {
            for (const bool success : {false, true}) {
                const auto description = credentials.Deliver(info, 0, success);
                UNIT_ASSERT(!description->Get()->Record.GetState().HasError());
                UNIT_ASSERT_VALUES_EQUAL(description->Get()->Record.GetState().HasDone(), done);
                UNIT_ASSERT_VALUES_EQUAL(
                    description->Get()->Record.GetConnectionParams().SerializeAsString(),
                    ExpectedDescription(config));
            }
        };
        check(false);
        holdDestination = false;
        runtime.Send(destinationResult.Release());
        AssertEventuallyDone(env, info);
        check(true);
        RestartController(env, info.ControllerId);
        check(true);
    }

    Y_UNIT_TEST_TWIN(ReplacementRejectsOldResultsAndAcceptsNew, ResourceId) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        const auto info = StartPausedReplicationWithSourceStreams(env);
        TCredentialResultGate credentials(env);
        Alter(env, info, MakeResolutionRequest(info, 132, ResourceId));
        credentials.Wait(1);
        auto replacement = MakeResolutionRequest(info, 133, ResourceId, "replacement-secret");
        const auto config = replacement->Record.GetConfig();
        Alter(env, info, std::move(replacement));
        credentials.Wait(2);
        auto& runtime = env.GetRuntime();
        const TString replacementValue = ResourceId ? "replacement-cloud" : "root@builtin";
        bool statsRequested = false;
        auto statsObserver = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableRequest>([&](const auto& ev) {
            if (runtime.FindActor(ev->Sender)->GetActivityType() == NKikimrServices::TActivity::REPLICATION_CONTROLLER_TARGET_DESCRIBER) {
                statsRequested = true;
            }
        });
        bool described = false;
        auto sourceObserver = runtime.AddObserver<NGRpcService::TEvProxyRuntimeEvent>([&](const auto& ev) {
            if (ev->Get()->GetRpcMethodName().EndsWith("/DescribeTable")) {
                UNIT_ASSERT(ev->Get()->GetYdbToken() == replacementValue);
                described = true;
            }
        });
        for (const bool success : {false, true}) {
            const auto description = credentials.Deliver(info, 0, success, "stale@builtin");
            UNIT_ASSERT(!description->Get()->Record.GetState().HasError());
            UNIT_ASSERT_VALUES_EQUAL(
                description->Get()->Record.GetConnectionParams().SerializeAsString(),
                ExpectedDescription(config));
        }
        if constexpr (!ResourceId) {
            NTestSuiteStatsDescription::DescribeStats(env, info, TDuration::Seconds(10));
            UNIT_ASSERT(!statsRequested);
            UNIT_ASSERT(!described);
        }
        const auto resolved = credentials.Deliver(info, 1, true, replacementValue);
        UNIT_ASSERT(!resolved->Get()->Record.GetState().HasError());
        if constexpr (ResourceId) {
            UNIT_ASSERT_VALUES_EQUAL(resolved->Get()->Record.GetConnectionParams().GetIamCredentials().GetResourceId(), replacementValue);
        } else {
            UNIT_ASSERT(!resolved->Get()->Record.GetConnectionParams().GetOAuthToken().HasToken());
            NTestSuiteStatsDescription::DescribeStats(env, info, TDuration::Seconds(10));
            UNIT_ASSERT(statsRequested);
            // Stats can time out in simulated time while the SDK is still opening
            // a session. Bound the wait for the source RPC in wall time.
            const auto deadline = TInstant::Now() + TDuration::Seconds(30);
            runtime.WaitFor("source DescribeTable with replacement credentials", [&] {
                return described || TInstant::Now() >= deadline;
            });
            UNIT_ASSERT_C(described, "Source did not receive DescribeTable within 30 seconds");
        }
        // A duplicate error after successful resolution must not undo it.
        UNIT_ASSERT(!credentials.Deliver(info, 1, false)->Get()->Record.GetState().HasError());
    }

    void CheckDeferredAlter(bool resourceId, bool done, bool drop = false) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartPausedReplicationWithSourceStreams(env);
        const auto targetId = DescribeReplication(env, info)->Get()->Record.GetTargets(0).GetId();
        CompleteDestinationImport(env, info, targetId);
        auto resume = MakeAlterReplicationRequest(info, 138);
        resume->Record.MutableSwitchState()->MutableStandBy();
        Alter(env, info, std::move(resume));
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        const auto schema = MakeSchemaChange();
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema, true));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())->Get()->Record.GetApplied());

        TCredentialResultGate credentials(env);
        auto update = MakeResolutionRequest(info, 136, resourceId);
        const auto config = update->Record.GetConfig();
        Alter(env, info, std::move(update));
        credentials.Wait(1);
        auto deferred = MakeAlterReplicationRequest(info, 137);
        if (done) {
            // Same config, same resolver identity: only DesiredState changes.
            deferred->Record.MutableConfig()->CopyFrom(config);
            deferred->Record.MutableSwitchState()->MutableDone()->SetFailoverMode(
                NKikimrReplication::TReplicationState::TDone::FAILOVER_MODE_FORCE);
        } else {
            deferred = MakeResolutionRequest(info, 137, resourceId, "replacement-secret");
            deferred->Record.MutableSwitchState()->MutablePaused();
        }
        const auto expected = ExpectedDescription(deferred->Record.GetConfig());
        Alter(env, info, std::move(deferred));
        const auto checkOldResults = [&](const TString& expected) {
            for (const bool success : {false, true}) {
                const auto description = credentials.Deliver(info, 0, success);
                UNIT_ASSERT(description->Get()->Record.GetState().HasStandBy());
                UNIT_ASSERT_VALUES_EQUAL(description->Get()->Record.GetConnectionParams().SerializeAsString(), expected);
            }
        };
        checkOldResults(expected);
        if (!done) {
            // Returning to the original config must not revive its resolver.
            auto restore = MakeAlterReplicationRequest(info, 139);
            restore->Record.MutableConfig()->CopyFrom(config);
            Alter(env, info, std::move(restore));
            checkOldResults(ExpectedDescription(config));
            auto changeVariant = MakeAlterReplicationRequest(info, 140);
            auto& auth = *changeVariant->Record.MutableConfig()->MutableSrcConnectionParams()->MutableStaticCredentials();
            auth.SetUser("replacement-user");
            auth.SetPassword("replacement-password");
            const auto params = ExpectedDescription(changeVariant->Record.GetConfig());
            Alter(env, info, std::move(changeVariant));
            checkOldResults(params);
        }
        if (drop) {
            auto request = MakeHolder<TEvController::TEvDropReplication>();
            info.PathId.ToProto(request->Record.MutablePathId());
            request->Record.MutableOperationId()->SetTxId(141);
            env.SendAsync(info.ControllerId, std::move(request));
            credentials.Wait(2);
            credentials.Deliver(info, 0, false);
            credentials.Deliver(info, 1, true);
            runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
            SendWorkerStopped(env, info.ControllerId, worker);
            const auto result = runtime.GrabEdgeEvent<TEvController::TEvDropReplicationResult>(env.GetSender(), TDuration::Seconds(30));
            UNIT_ASSERT(result);
            UNIT_ASSERT(result->Get()->Record.GetStatus() == NKikimrReplication::TEvDropReplicationResult::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/table1").GetPathDescription().GetTable().CdcStreamsSize(), 0);
            return;
        }

        bool destinationAltered = false;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->HasEvent()) {
                if (const auto* result = dynamic_cast<TEvPrivate::TEvAlterDstResult*>(ev->GetBase())) {
                    UNIT_ASSERT(result->IsSuccess());
                    destinationAltered = true;
                }
            }
        });
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema, false, true));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())->Get()->Record.GetCompleted());
        runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        SendWorkerStopped(env, info.ControllerId, worker);
        if (done) {
            // Advance the simulated scheduler while the local DDL completes;
            // wall-clock polling alone cannot deliver its scheduled events.
            runtime.WaitFor("deferred DONE destination cleanup", [&] { return destinationAltered; }, TDuration::Seconds(30));
            AssertEventuallyDone(env, info);
        } else {
            WaitForPaused(env, info);
        }
    }

    Y_UNIT_TEST_TWIN(ChangedCredentialsBeforeDeferredReset, ResourceId) {
        CheckDeferredAlter(ResourceId, false);
    }

    Y_UNIT_TEST_TWIN(SameCredentialsDuringDeferredDone, ResourceId) {
        CheckDeferredAlter(ResourceId, true);
    }

    Y_UNIT_TEST(DropDuringDeferredDoneResolvesFreshSecret) {
        CheckDeferredAlter(false, true, true);
    }

    Y_UNIT_TEST(DropAfterDoneResolvesFreshSecret) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartPausedReplicationWithSourceStreams(env);
        TCredentialResultGate credentials(env);
        auto done = MakeResolutionRequest(info, 134, false);
        done->Record.MutableSwitchState()->MutableDone()->SetFailoverMode(
            NKikimrReplication::TReplicationState::TDone::FAILOVER_MODE_FORCE);
        Alter(env, info, std::move(done));
        AssertEventuallyDone(env, info);
        UNIT_ASSERT(credentials.Pending.empty());
        RestartController(env, info.ControllerId);
        auto drop = MakeHolder<TEvController::TEvDropReplication>();
        info.PathId.ToProto(drop->Record.MutablePathId());
        drop->Record.MutableOperationId()->SetTxId(135);
        env.SendAsync(info.ControllerId, std::move(drop));
        credentials.Wait(1);
        credentials.Deliver(info, 0, true);
        const auto result = runtime.GrabEdgeEvent<TEvController::TEvDropReplicationResult>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Get()->Record.GetStatus() == NKikimrReplication::TEvDropReplicationResult::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/table1").GetPathDescription().GetTable().CdcStreamsSize(), 0);
        AssertDestinationWritable(env);
    }

    Y_UNIT_TEST(OrdinaryActiveDropCleansSourceAndRetainsReadonlyDestination) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        const auto info = StartReplication(env);
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto destination = env.GetPathId("/Root/replica1");
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/table1").GetPathDescription().GetTable().CdcStreamsSize(), 1);
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        auto drop = session.ExecuteSchemeQuery("DROP ASYNC REPLICATION `/Root/replication`;");
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        SendWorkerStopped(env, info.ControllerId, TWorkerId::Parse(run->Get()->Record.GetWorker()));
        const auto dropped = env.RunCall([&] { return drop.GetValueSync(); });
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/table1").GetPathDescription().GetTable().CdcStreamsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/replica1"), destination);
        AssertDestinationMode(env, "/Root/replica1", NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
    }

    enum class EForceDropDestination {
        Retain,
        Cascade,
    };

    enum class EForceDropRecovery {
        None,
        BeforeDrop,
        DuringDrop,
        LegacyAdmission,
        Escalation,
        EscalationReplay,
    };

    void CheckForceDropAfterDone(EForceDropDestination destinationMode,
            TVector<EForceDropRecovery> recoveries = {
                EForceDropRecovery::None, EForceDropRecovery::BeforeDrop, EForceDropRecovery::DuringDrop})
    {
        for (const auto recovery : recoveries) {
            const bool escalation = recovery == EForceDropRecovery::Escalation || recovery == EForceDropRecovery::EscalationReplay;
            const bool legacyAdmission = recovery == EForceDropRecovery::LegacyAdmission || escalation;
            const bool replay = recovery == EForceDropRecovery::LegacyAdmission || recovery == EForceDropRecovery::DuringDrop || recovery == EForceDropRecovery::EscalationReplay;
            TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
            auto& runtime = env.GetRuntime();
            const auto info = StartReplication(env);
            const auto waitDone = [&](TStringBuf stage) {
                UNIT_ASSERT_C(WaitFor([&] {
                    runtime.SimulateSleep(TDuration::MilliSeconds(100));
                    return DescribeReplication(env, info)->Get()->Record.GetState().HasDone();
                }, 150, TDuration::Zero()), "recovery=" << ui32(recovery) << " stage=" << stage << " state="
                    << DescribeReplication(env, info)->Get()->Record.GetState().DebugString());
            };
            const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
            const auto destination = env.GetPathId("/Root/replica1");
            CreateSourceTable(env, "unrelated");
            TCredentialResultGate credentials(env);
            auto client = CreateTableClient(env);
            auto session = CreateTableSession(env, client);
            const auto paused = env.RunCall([&] {
                return session.ExecuteSchemeQuery(
                    "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');").GetValueSync();
            });
            UNIT_ASSERT_C(paused.IsSuccess(), paused.GetIssues().ToString());
            runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
            SendWorkerStopped(env, info.ControllerId, TWorkerId::Parse(run->Get()->Record.GetWorker()));
            WaitForPaused(env, info);
            const auto unavailable = env.RunCall([&] {
                return session.ExecuteSchemeQuery(TStringBuilder()
                    << "ALTER ASYNC REPLICATION `/Root/replication` SET (ENDPOINT = 'localhost:1', "
                    << (legacyAdmission ? "TOKEN = 'root@builtin'" : "TOKEN_SECRET_PATH = '/Root/unavailable-source-secret'")
                    << ");").GetValueSync();
            });
            UNIT_ASSERT_C(unavailable.IsSuccess(), unavailable.GetIssues().ToString());
            if (!legacyAdmission) {
                credentials.Wait(1);
            }
            const auto done = env.RunCall([&] {
                return session.ExecuteSchemeQuery(
                    "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');").GetValueSync();
            });
            UNIT_ASSERT_C(done.IsSuccess(), done.GetIssues().ToString());
            waitDone("initial DONE");
            AssertDestinationWritable(env);
            // DONE cancels the pre-DONE resolver; keep detecting new lookups.
            credentials.Pending.clear();
            if (recovery == EForceDropRecovery::BeforeDrop) {
                RestartController(env, info.ControllerId);
                waitDone("reloaded DONE");
            }
            ui32 sourceRequests = 0;
            TActorId streamRemover;
            bool streamRemoverStopped = false;
            auto observer = runtime.AddObserver<TEvYdbProxy::TEvAlterTableRequest>([&](auto& ev) {
                ++sourceRequests;
                if (legacyAdmission) {
                    streamRemover = ev->Sender;
                    // An unresponsive source must leave ordinary removal pending.
                    ev.Reset();
                }
            });
            auto cancelObserver = runtime.AddObserver<TEvPrivate::TEvCancelDropStream>([&](auto& ev) {
                if (ev->Sender == streamRemover) {
                    streamRemoverStopped = true;
                }
            });
            TAutoPtr<IEventHandle> schemaRequest;
            TAutoPtr<IEventHandle> localCompletion;
            TAutoPtr<IEventHandle> controllerCompletion;
            auto completionObserver = runtime.AddObserver<TEvController::TEvDropReplicationResult>([&](auto& ev) {
                controllerCompletion.Reset(ev.Release());
            });
            THashMap<ui64, THashSet<TActorId>> completionSubscribers;
            auto subscriptionObserver = runtime.AddObserver<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionRegistered>([&](const auto& ev) {
                completionSubscribers[ev->Get()->Record.GetTxId()].insert(ev->Recipient);
            });
            NKikimrReplication::TEvDropReplication ordinaryRequest;
            auto admissionObserver = runtime.AddObserver<TEvController::TEvDropReplication>([&](auto& ev) {
                if (ev->Get()->Record.GetSourceCleanup() == NKikimrReplication::SOURCE_CLEANUP_POLICY_DROP) {
                    ordinaryRequest.CopyFrom(ev->Get()->Record);
                }
            });
            bool holdRequest = replay || escalation;
            auto replayObserver = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
                if (holdRequest && ev->GetTypeRewrite() == TEvController::TEvDropReplication::EventType
                    && ev->Get<TEvController::TEvDropReplication>()->Record.GetSourceCleanup()
                        == NKikimrReplication::SOURCE_CLEANUP_POLICY_ABANDON)
                {
                    schemaRequest = std::move(ev);
                } else if (replay
                    && (ev->GetTypeRewrite() == TEvPrivate::TEvDropStreamResult::EventType
                        || ev->GetTypeRewrite() == TEvPrivate::TEvDropDstResult::EventType))
                {
                    localCompletion = std::move(ev);
                }
            });
            const auto query = TStringBuilder() << "DROP ASYNC REPLICATION `/Root/replication`"
                << (destinationMode == EForceDropDestination::Cascade ? " CASCADE" : "") << " FORCE;";
            auto ordinarySession = escalation ? CreateTableSession(env, client) : session;
            auto duplicateSession = escalation ? CreateTableSession(env, client) : session;
            auto mismatchSession = escalation ? CreateTableSession(env, client) : session;
            auto repeatedSession = escalation ? CreateTableSession(env, client) : session;
            decltype(session.ExecuteSchemeQuery(query)) ordinaryDrop;
            decltype(session.ExecuteSchemeQuery(query)) repeatedForce;
            if (escalation) {
                const auto ordinaryQuery = TStringBuilder() << "DROP ASYNC REPLICATION `/Root/replication`"
                                                            << (destinationMode == EForceDropDestination::Cascade ? " CASCADE" : "") << ";";
                ordinaryDrop = ordinarySession.ExecuteSchemeQuery(ordinaryQuery,
                                                                  NYdb::NTable::TExecSchemeQuerySettings().ClientTimeout(TDuration::Seconds(15)));
                runtime.WaitFor("ordinary DROP blocked on source removal", [&] { return bool(streamRemover); }, TDuration::Seconds(30));
                UNIT_ASSERT(!ordinaryDrop.HasValue());
                UNIT_ASSERT(ordinaryRequest.HasOperationId());
                const auto duplicate = env.RunCall([&] {
                    return duplicateSession.ExecuteSchemeQuery(ordinaryQuery,
                                                               NYdb::NTable::TExecSchemeQuerySettings().ClientTimeout(TDuration::Seconds(15)))
                        .GetValueSync();
                });
                UNIT_ASSERT_C(!duplicate.IsSuccess() && duplicate.GetIssues().ToString().find("path is being deleted right now") != std::string::npos,
                              duplicate.GetIssues().ToString());
                const auto mismatch = env.RunCall([&] {
                    return mismatchSession.ExecuteSchemeQuery(TStringBuilder() << "DROP ASYNC REPLICATION `/Root/replication`"
                                                                               << (destinationMode == EForceDropDestination::Cascade ? "" : " CASCADE") << " FORCE;",
                                                              NYdb::NTable::TExecSchemeQuerySettings().ClientTimeout(TDuration::Seconds(15)))
                        .GetValueSync();
                });
                const auto mismatchIssues = mismatch.GetIssues().ToString();
                UNIT_ASSERT_C(!mismatch.IsSuccess() && (mismatchIssues.find("path is being deleted right now") != std::string::npos || mismatchIssues.find("CASCADE") != std::string::npos || mismatchIssues.find("cascade") != std::string::npos), mismatchIssues);
                UNIT_ASSERT(!ordinaryDrop.HasValue());
                if (replay) {
                    // A later failed part must undo both accepted escalations.
                    // Otherwise the real FORCE below sees ABANDON in memory,
                    // omits persistence, and reboots back to ordinary DROP.
                    auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
                    request->Record.SetTxId(900001);
                    for (ui32 i = 0; i < 3; ++i) {
                        auto* tx = request->Record.AddTransaction();
                        tx->SetWorkingDir("/Root");
                        const bool cascade = destinationMode == EForceDropDestination::Cascade;
                        tx->SetOperationType((i < 2 ? cascade : !cascade)
                                                 ? NKikimrSchemeOp::ESchemeOpDropReplicationCascade
                                                 : NKikimrSchemeOp::ESchemeOpDropReplication);
                        tx->MutableDrop()->SetName("replication");
                        tx->MutableDrop()->SetReplicationSourceCleanup(NKikimrReplication::SOURCE_CLEANUP_POLICY_ABANDON);
                    }
                    const auto rejected = env.Send<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(
                        info.PathId.OwnerId, request.Release());
                    UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->Record.GetStatus(), NKikimrScheme::StatusPreconditionFailed);
                    UNIT_ASSERT_C(rejected->Get()->Record.GetReason().Contains("CASCADE"), rejected->Get()->Record.GetReason());
                    UNIT_ASSERT(!schemaRequest);
                    UNIT_ASSERT(!ordinaryDrop.HasValue());
                }
            }
            auto drop = session.ExecuteSchemeQuery(query,
                NYdb::NTable::TExecSchemeQuerySettings().ClientTimeout(TDuration::Seconds(15)));
            if (escalation) {
                runtime.WaitFor("public FORCE upgrades pending DROP", [&] {
                    return bool(schemaRequest) || drop.HasValue();
                }, TDuration::Seconds(30));
                UNIT_ASSERT_C(schemaRequest, "public FORCE rejected before controller escalation: "
                                                 << (drop.HasValue() ? drop.GetValueSync().GetIssues().ToString() : std::string("no reply")));
                UNIT_ASSERT_VALUES_EQUAL(schemaRequest->Get<TEvController::TEvDropReplication>()->Record.GetOperationId().SerializeAsString(),
                                         ordinaryRequest.GetOperationId().SerializeAsString());
                UNIT_ASSERT(!drop.HasValue());
                repeatedForce = repeatedSession.ExecuteSchemeQuery(query,
                                                                   NYdb::NTable::TExecSchemeQuerySettings().ClientTimeout(TDuration::Seconds(15)));
                // The ordinary DROP and both FORCE callers must subscribe before deletion can finish.
                runtime.WaitFor("all DROP callers subscribed to the original transaction", [&] {
                    return completionSubscribers[ordinaryRequest.GetOperationId().GetTxId()].size() == 3;
                }, TDuration::Seconds(30));
                UNIT_ASSERT(!repeatedForce.HasValue());
                if (!replay) {
                    holdRequest = false;
                    runtime.Send(schemaRequest.Release());
                }
            }
            if (replay) {
                runtime.WaitFor("DROP before controller admission", [&] { return bool(schemaRequest); }, TDuration::Seconds(30));
                const auto oldSender = schemaRequest->Sender;
                const auto original = schemaRequest->Get<TEvController::TEvDropReplication>()->Record;
                const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
                if (legacyAdmission && !escalation) {
                    // Model an old receiver's admission without changing the
                    // original FORCE request durably owned by SchemeShard.
                    auto legacy = MakeHolder<TEvController::TEvDropReplication>();
                    legacy->Record.CopyFrom(original);
                    legacy->Record.ClearSourceCleanup();
                    runtime.Send(new IEventHandle(schemaRequest->GetRecipientRewrite(), oldSender, legacy.Release()));
                    runtime.WaitFor("legacy source removal pending", [&] { return bool(streamRemover); }, TDuration::Seconds(30));
                    UNIT_ASSERT_VALUES_EQUAL(ReadPersistedStreamState(runtime, info.ControllerId, worker),
                        ui32(TReplication::EStreamState::Removing));
                }
                const auto dstState = ReadPersistedDstState(runtime, info.ControllerId, worker);
                RebootTablet(runtime, info.PathId.OwnerId, env.GetSender());
                runtime.WaitFor("DROP replayed by restarted SchemeShard", [&] {
                    return schemaRequest && schemaRequest->Sender != oldSender;
                }, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL(schemaRequest->Get<TEvController::TEvDropReplication>()->Record.SerializeAsString(),
                    original.SerializeAsString());
                holdRequest = false;
                runtime.Send(schemaRequest.Release());
                if (legacyAdmission) {
                    runtime.WaitFor("replayed FORCE abandons source remover", [&] { return streamRemoverStopped; }, TDuration::Seconds(30));
                }
                runtime.WaitFor("DROP after durable controller admission", [&] { return bool(localCompletion); }, TDuration::Seconds(30));
                if (legacyAdmission) {
                    UNIT_ASSERT(ReadPersistedDstState(runtime, info.ControllerId, worker) == dstState);
                }
                NTestSuiteTargetDiscoveryResults::AssertPersistedCounts(env, info, 1);
                UNIT_ASSERT_VALUES_EQUAL(ReadPersistedStreamState(runtime, info.ControllerId,
                    TWorkerId::Parse(run->Get()->Record.GetWorker())), ui32(TReplication::EStreamState::Removed));
                replayObserver.Remove();
                localCompletion.Reset();
                RestartController(env, info.ControllerId);
            }
            runtime.WaitFor("DROP controller completion", [&] { return bool(controllerCompletion); }, TDuration::Seconds(30));
            if (escalation) {
                UNIT_ASSERT(streamRemoverStopped);
            }
            UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetStatus()
                == NKikimrReplication::TEvDescribeReplicationResult::NOT_FOUND);
            NTestSuiteTargetDiscoveryResults::AssertPersistedCounts(env, info, 0);
            for (const auto* table : {"Workers", "SchemaBarrierWorkers", "IndexBuildWorkers"}) {
                const auto result = ReadControllerQuery(runtime, info.ControllerId, Sprintf(R"((
                    (let range '('('ReplicationId (Uint64 '1) (Uint64 '1)) '('TargetId (Null) (Void)) '('WorkerId (Null) (Void))))
                    (return (AsList (SetResult 'Rows (SelectRange '%s range '('ReplicationId) '())))))
                )", table));
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetValue().GetStruct(0).GetOptional().GetStruct(0).ListSize(), 0, table);
            }
            // Public DROP deletes the controller tablet after this reply.
            RebootTablet(runtime, info.ControllerId, env.GetSender());
            UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetStatus()
                == NKikimrReplication::TEvDescribeReplicationResult::NOT_FOUND);
            if (escalation && !replay) {
                UNIT_ASSERT(!ordinaryDrop.HasValue());
                UNIT_ASSERT(!drop.HasValue());
                UNIT_ASSERT(!repeatedForce.HasValue());
            }
            completionObserver.Remove();
            const auto dropTxId = controllerCompletion->Get<TEvController::TEvDropReplicationResult>()->Record.GetOperationId().GetTxId();
            runtime.Send(controllerCompletion.Release());
            const auto dropped = env.RunCall([&] { return drop.GetValueSync(); });
            UNIT_ASSERT_C(dropped.IsSuccess() || (replay
                && dropped.GetStatus() == NYdb::EStatus::UNAVAILABLE
                && dropped.GetIssues().ToString().find("Connection to tablet was lost") != std::string::npos),
                dropped.GetIssues().ToString());
            if (escalation) {
                for (auto* pending : {&ordinaryDrop, &repeatedForce}) {
                    const auto result = env.RunCall([&] { return pending->GetValueSync(); });
                    UNIT_ASSERT_C(result.IsSuccess() || (replay && result.GetStatus() == NYdb::EStatus::UNAVAILABLE && result.GetIssues().ToString().find("Connection to tablet was lost") != std::string::npos),
                                  result.GetIssues().ToString());
                }
            }
            // A replay can lose client pipes before the original DROP has committed.
            env.SendAsync(info.PathId.OwnerId, new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(dropTxId));
            const auto completion = runtime.GrabEdgeEvent<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(
                env.GetSender(), TDuration::Seconds(30));
            UNIT_ASSERT_C(completion, "FORCE DROP did not commit, recovery=" << ui32(recovery));
            UNIT_ASSERT_VALUES_EQUAL(completion->Get()->Record.GetTxId(), dropTxId);
            UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replication").GetSchemeStatus(), NKikimrScheme::StatusPathDoesNotExist);
            if (destinationMode == EForceDropDestination::Cascade) {
                UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetSchemeStatus(), NKikimrScheme::StatusPathDoesNotExist);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/replica1"), destination);
                AssertDestinationWritable(env);
                const auto write = env.RunCall([&] {
                    return session.ExecuteDataQuery(
                        "UPSERT INTO `/Root/replica1` (key, value) VALUES (1, 'writable');",
                        NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
                });
                UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
            }
            UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/table1").GetPathDescription().GetTable().CdcStreamsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/unrelated").GetSchemeStatus(), NKikimrScheme::StatusSuccess);
            UNIT_ASSERT(credentials.Pending.empty());
            UNIT_ASSERT_VALUES_EQUAL(sourceRequests, legacyAdmission ? 1 : 0);
        }
    }

    Y_UNIT_TEST(ForceDropAfterDoneWithoutSourceRetainsWritableDestination) {
        CheckForceDropAfterDone(EForceDropDestination::Retain);
    }

    Y_UNIT_TEST(ForceDropCascadeAfterDoneWithoutSourceDeletesOwnedDestination) {
        CheckForceDropAfterDone(EForceDropDestination::Cascade);
    }

    Y_UNIT_TEST_TWIN(PublicForceEscalatesPendingDrop, Cascade) {
        CheckForceDropAfterDone(Cascade ? EForceDropDestination::Cascade : EForceDropDestination::Retain,
                                {EForceDropRecovery::Escalation});
    }

    Y_UNIT_TEST_TWIN(PublicForceEscalationReplayedAfterRestart, Cascade) {
        CheckForceDropAfterDone(Cascade ? EForceDropDestination::Cascade : EForceDropDestination::Retain,
                                {EForceDropRecovery::EscalationReplay});
    }

    Y_UNIT_TEST_TWIN(ForceDropReplayedAfterLegacyAdmission, Cascade) {
        CheckForceDropAfterDone(Cascade ? EForceDropDestination::Cascade : EForceDropDestination::Retain,
            {EForceDropRecovery::LegacyAdmission});
    }
}

Y_UNIT_TEST_SUITE(StreamResultFreshness) {
    void CheckReplacement(bool describeOnly, bool currentFailure) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        CreateSourceTable(env, "bootstrap");
        runtime.GetAppData().ReplicationConfig.MutableSchemeOperationLimits()->SetInflightCreateStreamLimit(1);

        TVector<TAutoPtr<IEventHandle>> pending;
        bool holdResults = !describeOnly;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (!holdResults || ev->Cookie || !ev->HasEvent()) {
                return;
            }

            const auto* result = dynamic_cast<TEvPrivate::TEvCreateStreamResult*>(ev->GetBase());
            if (!result) {
                return;
            }

            UNIT_ASSERT_C(result->IsSuccess(), result->Status.GetIssues().ToString());
            pending.push_back(std::move(ev));
        });
        const auto info = StartReplication(env);
        if (describeOnly) {
            const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
            const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
            ClearStreamSchemaChanges(env, info.ControllerId, worker);
            holdResults = true;
            RestartController(env, info.ControllerId);
        }
        // Source setup uses real SDK callbacks. Bound both replies by the test
        // runner's wall-clock timeout rather than a simulated deadline.
        runtime.WaitFor("obsolete source setup result", [&] { return pending.size() == 1; });
        const auto* obsolete = pending[0]->Get<TEvPrivate::TEvCreateStreamResult>();
        const TWorkerId worker(obsolete->ReplicationId, obsolete->TargetId, 0);
        const auto obsoleteActor = pending[0]->Sender;
        const auto readStreamState = [&] {
            return ReadPersistedStreamState(runtime, info.ControllerId, worker);
        };
        const auto originalState = readStreamState();
        UNIT_ASSERT_VALUES_EQUAL(
            originalState,
            static_cast<ui32>(describeOnly
                ? TReplication::EStreamState::Ready : TReplication::EStreamState::Creating));

        // PAUSE shuts down the creator while leaving the same stream state.
        // Hold its replacement's real success so an old callback can race it.
        RequestPause(env, info, 160);
        const auto sendResult = [&](const TActorId& actor, NYdb::EStatus status) {
            runtime.Send(IEventHandle::New(
                ResolveTablet(runtime, info.ControllerId),
                actor,
                NActors::NewEvent<TEvPrivate::TEvCreateStreamResult>(
                    worker.ReplicationId(),
                    worker.TargetId(),
                    NYdb::TStatus(status, {})),
                0,
                1));
        };
        const auto assertUnchanged = [&] {
            UNIT_ASSERT(!DescribeReplication(env, info)->Get()->Record.GetState().HasError());
            UNIT_ASSERT_VALUES_EQUAL(readStreamState(), originalState);
            UNIT_ASSERT(!ReadStreamSchemaChanges(env, info.ControllerId, worker).has_value());
        };
        // Even an obsolete result must release its own limiter permit. With a
        // limit of one, the replacement cannot finish before this callback.
        sendResult(obsoleteActor, NYdb::EStatus::SCHEME_ERROR);
        assertUnchanged();
        runtime.WaitFor("replacement source setup result", [&] { return pending.size() == 2; });
        const auto currentActor = pending[1]->Sender;
        UNIT_ASSERT(currentActor != obsoleteActor);
        holdResults = false;
        runtime.Send(pending[0].Release());
        assertUnchanged();
        sendResult(obsoleteActor, NYdb::EStatus::SUCCESS);
        assertUnchanged();

        if (currentFailure) {
            sendResult(currentActor, NYdb::EStatus::SCHEME_ERROR);
            UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());
            UNIT_ASSERT_VALUES_EQUAL(readStreamState(), static_cast<ui32>(TReplication::EStreamState::Error));
            // A duplicate success must not overwrite the current failure.
            runtime.Send(pending[1].Release());
        } else {
            runtime.Send(pending[1].Release());
            runtime.WaitFor(
                "PAUSE after current source setup",
                [&] {
                    return DescribeReplication(env, info)->Get()->Record.GetState().HasPaused();
                },
                TDuration::Seconds(30));
            UNIT_ASSERT(ReadStreamSchemaChanges(env, info.ControllerId, worker).has_value());
            // A duplicate failure must not undo an accepted success.
            sendResult(currentActor, NYdb::EStatus::SCHEME_ERROR);
        }
        const auto assertFinal = [&] {
            const auto state = DescribeReplication(env, info)->Get()->Record.GetState();
            UNIT_ASSERT(currentFailure ? state.HasError() : state.HasPaused());
            UNIT_ASSERT_VALUES_EQUAL(
                readStreamState(),
                static_cast<ui32>(currentFailure
                    ? TReplication::EStreamState::Error : TReplication::EStreamState::Ready));
            const auto capability = ReadStreamSchemaChanges(env, info.ControllerId, worker);
            UNIT_ASSERT(capability.has_value());
            if (currentFailure) {
                UNIT_ASSERT(!*capability);
            }
        };
        assertFinal();
        sendResult(obsoleteActor, NYdb::EStatus::SCHEME_ERROR);
        sendResult(obsoleteActor, NYdb::EStatus::SUCCESS);
        assertFinal();
        RestartController(env, info.ControllerId);
        assertFinal();
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/table1").GetPathDescription().GetTable().CdcStreamsSize(), 1);
    }

    Y_UNIT_TEST_TWIN(CurrentSuccessAfterReplacement, DescribeOnly) {
        CheckReplacement(DescribeOnly, false);
    }

    Y_UNIT_TEST_TWIN(CurrentFailureAfterReplacement, DescribeOnly) {
        CheckReplacement(DescribeOnly, true);
    }
}

Y_UNIT_TEST_SUITE(StreamRetry) {
    void RetryPausedBootstrapWithPublicConfig(bool failConsumer, bool changeCredentials,
            TDuration responseDelay = TDuration::Zero()) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        CreateSourceTable(env, "bootstrap");
        ui32 workerStarts = 0;
        ui32 destinationCreators = 0;
        TTestActorRuntimeBase::TRegistrationObserver previousRegistrationObserver;
        previousRegistrationObserver = runtime.SetRegistrationObserverFunc(
            [&](
                TTestActorRuntimeBase& actorRuntime,
                const TActorId& parent,
                const TActorId& actorId)
            {
                previousRegistrationObserver(actorRuntime, parent, actorId);
                const auto activity = actorRuntime.FindActor(actorId)->GetActivityType();
                if (activity != NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_CREATOR) {
                    return;
                }

                ++destinationCreators;
            });
        Y_DEFER {
            runtime.SetRegistrationObserverFunc(std::move(previousRegistrationObserver));
        };

        bool rejectSource = true;
        bool holdResults = true;
        THashSet<TActorId> delayedCreators;
        TVector<TAutoPtr<IEventHandle>> pending;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (!ev->HasEvent()) {
                return;
            }
            if (ev->GetTypeRewrite() == TEvService::EvRunWorker) {
                ++workerStarts;
            }
            // Reject the real creator's source operation before it commits.
            // Consumer failure leaves the CDC stream itself already created.
            const auto rejectedEvent = failConsumer
                ? TEvYdbProxy::EvAlterTopicRequest : TEvYdbProxy::EvAlterTableRequest;
            if (rejectSource && ev->GetTypeRewrite() == rejectedEvent) {
                auto status = NYdb::TStatus(NYdb::EStatus::UNAUTHORIZED, {});
                IEventBase* response = failConsumer
                    ? static_cast<IEventBase*>(NActors::NewEvent<TEvYdbProxy::TEvAlterTopicResponse>(std::move(status)))
                    : static_cast<IEventBase*>(NActors::NewEvent<TEvYdbProxy::TEvAlterTableResponse>(std::move(status)));
                runtime.Send(IEventHandle::New(ev->Sender, ev->Recipient, response, 0, ev->Cookie));
                ev.Reset();
                rejectSource = false;
                return;
            }
            if (!holdResults) {
                return;
            }

            const auto* result = dynamic_cast<TEvPrivate::TEvCreateStreamResult*>(ev->GetBase());
            if (!result || !result->IsSuccess()) {
                return;
            }

            if (responseDelay && delayedCreators.insert(ev->Sender).second) {
                // Visit a timestamp past the old deadline before delivering the result.
                runtime.Schedule(IEventHandle::New(env.GetSender(), env.GetSender(), NActors::NewEvent<TEvents::TEvWakeup>()),
                    responseDelay - TDuration::Seconds(1));
                runtime.Schedule(ev.Release(), responseDelay);
                return;
            }

            pending.push_back(std::move(ev));
        });
        const auto info = StartReplication(
            env,
            1,
            changeCredentials ? "" : "root@builtin",
            false,
            false,
            NKikimrSchemeOp::EIndexTypeGlobal,
            true,
            false);
        // Source setup uses real SDK callbacks, independently of simulated
        // time. The test runner's wall-clock timeout bounds these waits.
        runtime.WaitFor(
            "failed PAUSED source setup",
            [&] {
                return DescribeReplication(env, info)->Get()->Record.GetState().HasError();
            });
        const auto failed = DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(failed->Get()->Record.TargetsSize(), 1);
        const TWorkerId worker(1, failed->Get()->Record.GetTargets(0).GetId(), 0);
        const auto readStream = [&] (TReplication::EStreamState expected) {
            NKikimrMiniKQL::TResult result;
            const auto query = Sprintf(
                R"((
                (let key '('('ReplicationId (Uint64 '1)) '('TargetId (Uint64 '%lu))))
                (return (AsList (SetResult 'Stream (SelectRow 'SrcStreams key '('Name 'ConsumerName 'State)))))
                ))",
                worker.TargetId());
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, info.ControllerId, query, result), NKikimrProto::OK);
            const auto& row = result.GetValue().GetStruct(0).GetOptional().GetOptional();
            UNIT_ASSERT_VALUES_EQUAL(row.GetStruct(2).GetOptional().GetUint32(), static_cast<ui32>(expected));
            // MiniKQL struct members are ordered by name: ConsumerName, Name, State.
            return std::make_pair(row.GetStruct(1).GetOptional().GetText(), row.GetStruct(0).GetOptional().GetText());
        };
        const auto stream = readStream(TReplication::EStreamState::Error);
        UNIT_ASSERT_VALUES_EQUAL(stream.second, "replicationConsumer");
        UNIT_ASSERT_VALUES_EQUAL(
            env.GetDescription("/Root/table1").GetPathDescription().GetTable().CdcStreamsSize(),
            failConsumer ? 1 : 0);

        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        const auto altered = env.RunCall([&] {
            return session.ExecuteSchemeQuery(R"(
                ALTER ASYNC REPLICATION `/Root/replication` SET (TOKEN = "root@builtin");
            )").GetValueSync();
        });
        UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());
        runtime.WaitFor(
            "retried source setup result",
            [&] { return pending.size() == 1; });
        UNIT_ASSERT_VALUES_EQUAL(readStream(TReplication::EStreamState::Creating), stream);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasPaused());

        // The retry must survive a crash between its durable reset and success.
        RestartController(env, info.ControllerId);
        runtime.WaitFor(
            "retried source setup after restart",
            [&] { return pending.size() == 2; });
        UNIT_ASSERT_VALUES_EQUAL(delayedCreators.size(), responseDelay ? 2 : 0);
        UNIT_ASSERT_VALUES_EQUAL(readStream(TReplication::EStreamState::Creating), stream);
        holdResults = false;
        runtime.Send(pending.back().Release());

        const auto assertPaused = [&] {
            runtime.WaitFor(
                "waiting import placeholder",
                [&] {
                    return ReadPersistedDstState(runtime, info.ControllerId, worker)
                        == TReplication::EDstState::WaitingImport;
                },
                TDuration::Seconds(30));
            const auto description = DescribeReplication(env, info);
            UNIT_ASSERT_C(description->Get()->Record.GetState().HasPaused(), description->Get()->Record.DebugString());
            NKikimrMiniKQL::TResult target;
            const auto query = Sprintf(
                R"((
                (let key '('('ReplicationId (Uint64 '1)) '('Id (Uint64 '%lu))))
                (return (AsList (SetResult 'Target (SelectRow 'Targets key '('DstState 'Issue)))))
                ))",
                worker.TargetId());
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, info.ControllerId, query, target), NKikimrProto::OK);
            const auto& row = target.GetValue().GetStruct(0).GetOptional().GetOptional();
            UNIT_ASSERT_VALUES_EQUAL(
                row.GetStruct(0).GetOptional().GetUint32(),
                static_cast<ui32>(TReplication::EDstState::WaitingImport));
            UNIT_ASSERT_VALUES_EQUAL(row.GetStruct(1).GetOptional().GetText(), "");
            UNIT_ASSERT_VALUES_EQUAL(readStream(TReplication::EStreamState::Ready), stream);
            UNIT_ASSERT_VALUES_EQUAL(destinationCreators, 1);
            UNIT_ASSERT_VALUES_EQUAL(workerStarts, 0);
            UNIT_ASSERT_VALUES_EQUAL(
                env.GetDescription("/Root/replica1").GetPathDescription()
                    .GetTable().GetReplicationConfig().GetImportState(),
                NKikimrSchemeOp::TTableReplicationConfig::WAITING_IMPORT);
            UNIT_ASSERT(env.GetDescription("/Root/replication").GetPathDescription()
                .GetReplicationDescription().GetState().HasPaused());
        };
        assertPaused();
        RestartController(env, info.ControllerId);
        assertPaused();
        const auto streams = env.GetDescription("/Root/table1").GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(streams.CdcStreamsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(streams.GetCdcStreams(0).GetName(), stream.first);
        auto request = THolder(NActors::NewEvent<TEvYdbProxy::TEvDescribeTopicRequest>(
            TStringBuilder() << "/Root/table1/" << stream.first,
            NYdb::NTopic::TDescribeTopicSettings()));
        const auto topic = env.Send<TEvYdbProxy::TEvDescribeTopicResponse>(env.GetYdbProxy(), std::move(request));
        UNIT_ASSERT_C(topic->Get()->Result.IsSuccess(), topic->Get()->Result.GetIssues().ToString());
        const auto& consumers = topic->Get()->Result.GetTopicDescription().GetConsumers();
        UNIT_ASSERT_VALUES_EQUAL(consumers.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(consumers[0].GetConsumerName(), stream.second);
    }

    Y_UNIT_TEST(PausedBootstrapCredentialRetry) {
        RetryPausedBootstrapWithPublicConfig(false, true);
    }

    Y_UNIT_TEST(PausedBootstrapCredentialRetryWithDelayedSourceResults) {
        RetryPausedBootstrapWithPublicConfig(false, true, TDuration::Minutes(1));
    }

    Y_UNIT_TEST(PausedBootstrapUnchangedCredentialRetryAfterConsumerFailure) {
        RetryPausedBootstrapWithPublicConfig(true, false);
    }

    Y_UNIT_TEST(PausedConfigPreservesDestinationError) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        CreateSourceTable(env, "bootstrap");
        const auto info = StartReplication(
            env,
            1,
            "root@builtin",
            false,
            false,
            NKikimrSchemeOp::EIndexTypeGlobal,
            true,
            false);
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        const auto alter = [&](const TString& settings) {
            return env.RunCall([&] {
                const TString query = TStringBuilder()
                    << "ALTER ASYNC REPLICATION `/Root/replication` SET (" << settings << ");";
                return session.ExecuteSchemeQuery(query).GetValueSync();
            });
        };
        runtime.WaitFor("discovered import target", [&] {
            return DescribeReplication(env, info)->Get()->Record.TargetsSize() == 1;
        }, TDuration::Seconds(30));
        const auto targetId = DescribeReplication(env, info)->Get()->Record.GetTargets(0).GetId();
        CompleteDestinationImport(env, info, targetId);
        UNIT_ASSERT(alter("STATE = \"STANDBY\"").IsSuccess());
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});

        // Fail the current PAUSE operation, preserving its alterer's identity.
        // A worker error after its normal stop would be an obsolete report.
        bool destinationFailed = false;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (destinationFailed || !ev->HasEvent()) {
                return;
            }
            const auto* result = dynamic_cast<TEvPrivate::TEvAlterDstResult*>(ev->GetBase());
            if (!result) {
                return;
            }

            UNIT_ASSERT(result->IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(result->ReplicationId, worker.ReplicationId());
            UNIT_ASSERT_VALUES_EQUAL(result->TargetId, worker.TargetId());
            ev.Reset(IEventHandle::New(
                ev->GetRecipientRewrite(),
                ev->Sender,
                NActors::NewEvent<TEvPrivate::TEvAlterDstResult>(
                    result->ReplicationId,
                    result->TargetId,
                    NKikimrScheme::StatusSchemeError,
                    "destination alter failed"),
                0,
                ev->Cookie));
            destinationFailed = true;
        });
        UNIT_ASSERT(alter("STATE = \"PAUSED\"").IsSuccess());
        SendWorkerStopped(env, info.ControllerId, worker);
        runtime.WaitFor(
            "destination error",
            [&] {
                return DescribeReplication(env, info)->Get()->Record.GetState().HasError();
            },
            TDuration::Seconds(30));
        UNIT_ASSERT(destinationFailed);
        const auto assertError = [&] {
            const auto state = DescribeReplication(env, info)->Get()->Record.GetState();
            UNIT_ASSERT_C(state.HasError(), state.DebugString());
            UNIT_ASSERT_C(state.DebugString().Contains("destination alter failed"), state.DebugString());
            AssertDestinationMode(
                env,
                "/Root/replica1",
                NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        };
        UNIT_ASSERT(alter("TOKEN = \"root@builtin\"").IsSuccess());
        assertError();
        RestartController(env, info.ControllerId);
        assertError();
    }

    Y_UNIT_TEST_TWIN(ResetSurvivesRestartBeforeSourceCompletion, Deferred) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        // Initialize local table services before the SDK creates its session.
        CreateSourceTable(env, "bootstrap");
        const auto info = StartReplication(env, Deferred ? 2 : 1);
        auto initialRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto barrierWorker = TWorkerId::Parse(initialRun->Get()->Record.GetWorker());
        if constexpr (Deferred) {
            initialRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        }
        const auto worker = TWorkerId::Parse(initialRun->Get()->Record.GetWorker());
        const auto schema = MakeSchemaChange();
        if constexpr (Deferred) {
            AttachWorkers(env, info.ControllerId, {barrierWorker, worker});
            env.SendAsync(info.ControllerId, MakeSchemaChangeReport(barrierWorker, schema));
            runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            env.SendAsync(info.ControllerId, MakeSchemaChangeReport(barrierWorker, schema, true));
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())
                ->Get()->Record.GetApplied());
        } else {
            AttachWorkers(env, info.ControllerId, {worker});
        }

        TVector<TAutoPtr<IEventHandle>> pending;
        bool holdResults = true;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (!holdResults || !ev->HasEvent()) {
                return;
            }

            const auto* result = dynamic_cast<TEvPrivate::TEvCreateStreamResult*>(ev->GetBase());
            if (!result) {
                return;
            }

            UNIT_ASSERT_C(result->IsSuccess(), result->Status.GetIssues().ToString());
            pending.push_back(std::move(ev));
        });
        const auto waitForResults = [&](ui32 count) {
            // Source setup uses real SDK callbacks, independently of simulated
            // time. The test runner's wall-clock timeout bounds these waits.
            runtime.WaitFor(Sprintf("source setup reply %u", count), [&] { return pending.size() >= count; });
        };
        const auto readStreamState = [&] {
            return ReadPersistedStreamState(runtime, info.ControllerId, worker);
        };
        const auto readDeferred = [&] {
            const auto query = Sprintf(
                R"((
                (let key '('('Id (Uint64 '%lu))))
                (return (AsList (SetResult 'Replication (SelectRow 'Replications key '('DeferredAlter)))))
            ))",
                worker.ReplicationId());
            const auto result = ReadControllerQuery(runtime, info.ControllerId, query);
            return result.GetValue().GetStruct(0).GetOptional().GetOptional().GetStruct(0).GetOptional().GetBool();
        };

        // A legacy stream requires capability discovery on restart. Fail its
        // real creator's reply so the controller durably records stream Error.
        ClearStreamSchemaChanges(env, info.ControllerId, worker);
        RestartController(env, info.ControllerId);
        waitForResults(1);
        if constexpr (Deferred) {
            AttachWorkers(env, info.ControllerId, {barrierWorker});
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())
                ->Get()->Record.GetApplied());
        }
        holdResults = false;
        runtime.Send(IEventHandle::New(
            ResolveTablet(runtime, info.ControllerId),
            pending[0]->Sender,
            NActors::NewEvent<TEvPrivate::TEvCreateStreamResult>(
                worker.ReplicationId(),
                worker.TargetId(),
                NYdb::TStatus(NYdb::EStatus::SCHEME_ERROR, {}))));
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());
        holdResults = true;
        UNIT_ASSERT_VALUES_EQUAL(readStreamState(), static_cast<ui32>(TReplication::EStreamState::Error));

        if constexpr (Deferred) {
            // PAUSE recovers the replication but retains the unfinished Applied
            // barrier and failed stream. STANDBY must wait for that barrier.
            RequestPause(env, info, 150);
            UNIT_ASSERT(readDeferred());
            UNIT_ASSERT_VALUES_EQUAL(readStreamState(), static_cast<ui32>(TReplication::EStreamState::Error));
        }
        auto resume = MakeAlterReplicationRequest(info, 151);
        resume->Record.MutableSwitchState()->MutableStandBy();
        const auto altered = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(resume));
        UNIT_ASSERT_VALUES_EQUAL(altered->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        if constexpr (Deferred) {
            UNIT_ASSERT(readDeferred());
            UNIT_ASSERT_VALUES_EQUAL(readStreamState(), static_cast<ui32>(TReplication::EStreamState::Error));
            env.SendAsync(info.ControllerId, MakeSchemaChangeReport(barrierWorker, schema, false, true));
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())
                ->Get()->Record.GetCompleted());
        }
        waitForResults(2);
        UNIT_ASSERT(!readDeferred());
        UNIT_ASSERT_VALUES_EQUAL(readStreamState(), static_cast<ui32>(TReplication::EStreamState::Creating));

        // Crash after the reset commits, before the source result can commit.
        // Recovery must start a new creator, rather than reload stream Error.
        RestartController(env, info.ControllerId);
        env.SendAsync(info.ControllerId, new TEvService::TEvStatus());
        waitForResults(3);
        UNIT_ASSERT_VALUES_EQUAL(readStreamState(), static_cast<ui32>(TReplication::EStreamState::Creating));
        holdResults = false;
        runtime.Send(pending.back().Release());
        auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        if constexpr (Deferred) {
            if (TWorkerId::Parse(run->Get()->Record.GetWorker()) == barrierWorker) {
                run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(run->Get()->Record.GetWorker()), worker);
        UNIT_ASSERT_VALUES_EQUAL(readStreamState(), static_cast<ui32>(TReplication::EStreamState::Ready));
        UNIT_ASSERT(ReadStreamSchemaChanges(env, info.ControllerId, worker).has_value());
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());
        for (ui32 i = 1; i <= (Deferred ? 2 : 1); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                env.GetDescription(Sprintf("/Root/table%u", i))
                    .GetPathDescription().GetTable().CdcStreamsSize(),
                1);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            run->Get()->Record.GetCommand().GetRemoteTopicReader().SerializeAsString(),
            initialRun->Get()->Record.GetCommand().GetRemoteTopicReader().SerializeAsString());
        UNIT_ASSERT_VALUES_EQUAL(
            run->Get()->Record.GetCommand().GetLocalTableWriter().SerializeAsString(),
            initialRun->Get()->Record.GetCommand().GetLocalTableWriter().SerializeAsString());
    }
}

Y_UNIT_TEST_SUITE(AttachmentLifecycle) {
    Y_UNIT_TEST(PublicDoneRetriesResourceExhaustionAcrossRestart) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        CreateSourceTable(env, "bootstrap");
        const auto info = StartReplication(env);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        const auto destination = env.GetPathId("/Root/replica1");
        AssertDestinationMode(
            env,
            "/Root/replica1",
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);

        bool exhausted = true;
        ui32 rejected = 0;
        auto observer = runtime.AddObserver<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(
            [&](NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::TPtr& ev) {
                if (!exhausted) {
                    return;
                }
                for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                    if (tx.GetOperationType() != NKikimrSchemeOp::ESchemeOpAlterTable) {
                        continue;
                    }

                    const auto& alter = tx.GetAlterTable();
                    const auto mode = alter.GetReplicationConfig().GetMode();
                    if (!alter.HasReplicationConfig()
                        || mode != NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE
                        || alter.GetPathId().GetLocalId() != destination.LocalPathId)
                    {
                        continue;
                    }

                    // Reject before the DDL is submitted, as SchemeShard's
                    // in-flight limit does in ProcessOperationParts.
                    runtime.EnableScheduleForActor(ev->Sender);
                    auto* response = new NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult(
                        NKikimrScheme::StatusResourceExhausted,
                        ev->Get()->Record.GetTxId(),
                        destination.OwnerId,
                        "injected in-flight operation limit");
                    runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response));
                    ++rejected;
                    ev.Reset();
                    return;
                }
            });

        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        const auto done = [&] {
            return env.RunCall([&] {
                return session.ExecuteSchemeQuery(R"(
                    ALTER ASYNC REPLICATION `/Root/replication`
                    SET (STATE = "DONE", FAILOVER_MODE = "FORCE");
                )").GetValueSync();
            });
        };
        const auto accepted = done();
        UNIT_ASSERT_C(accepted.IsSuccess(), accepted.GetIssues().ToString());
        SendWorkerStopped(env, info.ControllerId, worker);
        runtime.WaitFor(
            "destination detach retry",
            [&] { return rejected >= 2; },
            TDuration::Seconds(60));
        const auto state = DescribeReplication(env, info)->Get()->Record.GetState();
        UNIT_ASSERT_C(!state.HasError() && !state.HasDone(), state.DebugString());
        // Public SchemeShard state is already terminal: another DONE cannot
        // recover cleanup. The accepted operation must make progress itself.
        UNIT_ASSERT(env.GetDescription("/Root/replication").GetPathDescription()
            .GetReplicationDescription().GetState().HasDone());
        const auto repeated = done();
        UNIT_ASSERT(!repeated.IsSuccess());

        RestartController(env, info.ControllerId);
        const auto beforeRestart = rejected;
        runtime.WaitFor(
            "destination detach retry after restart",
            [&] {
                return rejected > beforeRestart;
            },
            TDuration::Seconds(60));
        exhausted = false;
        runtime.WaitFor(
            "completed destination detach",
            [&] {
                return DescribeReplication(env, info)->Get()->Record.GetState().HasDone();
            },
            TDuration::Seconds(60));
        AssertDestinationWritable(env);
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/replica1"), destination);
        const auto write = env.RunCall([&] {
            return session.ExecuteDataQuery(
                "UPSERT INTO `/Root/replica1` (key, value) VALUES (1, 'writable');",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        RestartController(env, info.ControllerId);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasDone());
        AssertDestinationWritable(env);
    }

    Y_UNIT_TEST_TWIN(ObsoletePauseResultDuringDone, Restart) {
        TTestEnv env;
        auto& runtime = env.GetRuntime();
        const auto pending = StartImportedReplication(env);
        const auto& info = pending.Info;
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        const auto controller = InstallControllerGate(
            env,
            info.ControllerId,
            [](THolder<IActor> actor, TActorId notify) {
                return new TDstAlterResultGate(std::move(actor), notify);
            });
        RequestPause(env, info, 130);
        UNIT_ASSERT_C(
            runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30)),
            "PAUSE did not stop the worker");
        SendWorkerStopped(env, info.ControllerId, worker);
        const auto paused = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT_C(paused, "PAUSE destination result was not captured");
        UNIT_ASSERT_VALUES_EQUAL(paused->Get()->Tag, TDstAlterResultGate::Blocked);
        const auto obsolete = paused->Sender;

        // Hold the replacement before it can submit detach DDL.
        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), env.GetSender());
        Y_DEFER { runtime.RegisterService(MakeTxProxyID(), txProxy); };
        const auto altered = env.Send<TEvController::TEvAlterReplicationResult>(
            info.ControllerId,
            MakeDoneRequest(info, 131));
        UNIT_ASSERT_VALUES_EQUAL(
            altered->Get()->Record.GetStatus(),
            NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        const auto allocation = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT_C(allocation, "Replacement DONE actor did not request an allocation");
        // Keep only this request delayed; table descriptions also use TxProxy.
        runtime.RegisterService(MakeTxProxyID(), txProxy);
        UNIT_ASSERT(allocation->Sender != obsolete);
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TDstAlterResultGate::Release));
        UNIT_ASSERT(!DescribeReplication(env, info)->Get()->Record.GetState().HasDone());
        for (const bool success : {false, true}) {
            runtime.Send(IEventHandle::New(
                controller,
                obsolete,
                success
                    ? NActors::NewEvent<TEvPrivate::TEvAlterDstResult>(1, worker.TargetId())
                    : NActors::NewEvent<TEvPrivate::TEvAlterDstResult>(
                        1,
                        worker.TargetId(),
                        NKikimrScheme::StatusSchemeError,
                        "obsolete PAUSE failure")));
            const auto state = DescribeReplication(env, info)->Get()->Record.GetState();
            UNIT_ASSERT(!state.HasDone());
            UNIT_ASSERT(!state.HasError());
        }
        AssertDestinationMode(
            env,
            "/Root/replica1",
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);

        if constexpr (Restart) {
            RestartController(env, info.ControllerId);
        } else {
            runtime.Send(allocation->Forward(txProxy));
        }
        AssertEventuallyDone(env, info);
        AssertDestinationWritable(env);
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/replica1"), pending.DstPathId);
        auto client = CreateTableClient(env);
        const auto write = client.RetryOperationSync([](NYdb::NTable::TSession session) {
            return session.ExecuteDataQuery(
                "UPSERT INTO `/Root/replica1` (key, value) VALUES (1, 'writable');",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        runtime.Send(IEventHandle::New(
            ResolveTablet(runtime, info.ControllerId),
            obsolete,
            NActors::NewEvent<TEvPrivate::TEvAlterDstResult>(
                1,
                worker.TargetId(),
                NKikimrScheme::StatusSchemeError,
                "duplicate obsolete failure")));
        AssertEventuallyDone(env, info);
        RestartController(env, info.ControllerId);
        AssertEventuallyDone(env, info);
        AssertDestinationWritable(env);
    }

    Y_UNIT_TEST(ShouldDetachAllDestinationsWhenDoneArrivesWhileOnlySomeArePaused) {
        // given
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto workers = AttachWorkersOfTwoTargets(env, info);
        TEvTxUserProxy::TEvProposeTransaction::TPtr commit;
        auto commits = runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](TEvTxUserProxy::TEvProposeTransaction::TPtr& ev) {
            if (ev->Get()->Record.GetTransaction().HasCommitWrites()) {
                commit = std::move(ev);
            }
        });
        env.Send<TEvService::TEvTxIdResult>(info.ControllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}));
        SendHeartbeat(env, info.ControllerId, workers.first, TRowVersion(10000, 0));
        SendHeartbeat(env, info.ControllerId, workers.second, TRowVersion(10000, 0));
        runtime.WaitFor("GLOBAL commit", [&] { return bool(commit); }, TDuration::Seconds(30));
        RequestPause(env, info, 134);
        for (ui32 i = 0; i < 2; ++i) {
            UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30)),
                "PAUSE did not stop both workers");
        }
        SendWorkerStopped(env, info.ControllerId, workers.first);
        runtime.WaitFor("first destination paused", [&] {
            return ReadPersistedDstState(runtime, info.ControllerId, workers.first) == TReplication::EDstState::Paused;
        }, TDuration::Seconds(30));
        const auto done = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, MakeDoneRequest(info, 135));
        UNIT_ASSERT_VALUES_EQUAL(done->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);

        // when
        SendWorkerStopped(env, info.ControllerId, workers.second);

        // then
        runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT_C(!DescribeReplication(env, info)->Get()->Record.GetState().HasDone(),
            "DONE completed while the destination paused before it was still read-only");
        auto success = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>();
        success->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        runtime.Send(new IEventHandle(commit->Sender, env.GetSender(), success.Release(), 0, commit->Cookie));
        runtime.WaitFor("completed DONE", [&] {
            return DescribeReplication(env, info)->Get()->Record.GetState().HasDone();
        }, TDuration::Seconds(60));
        for (const auto* path : {"/Root/replica1", "/Root/replica2"}) {
            AssertDestinationMode(env, path, NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
        }
    }

    Y_UNIT_TEST_TWIN(ShouldFinishDoneWhenWorkerFailsWhileGlobalCommitIsInFlight, CommitStartsAtSchemaBarrierEnd) {
        // given
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        TEvTxUserProxy::TEvProposeTransaction::TPtr commit;
        auto commits = runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](TEvTxUserProxy::TEvProposeTransaction::TPtr& ev) {
            if (ev->Get()->Record.GetTransaction().HasCommitWrites()) {
                commit = std::move(ev);
            }
        });
        const auto schema = MakeSchemaChange();
        if (CommitStartsAtSchemaBarrierEnd) {
            env.Send<TEvService::TEvSchemaChangeResult>(info.ControllerId, MakeSchemaChangeReport(worker, schema));
        }
        env.Send<TEvService::TEvTxIdResult>(info.ControllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}));
        const auto done = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, MakeDoneRequest(info, 139));
        UNIT_ASSERT_VALUES_EQUAL(done->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        if (CommitStartsAtSchemaBarrierEnd) {
            CompleteSchemaChange(env, info.ControllerId, worker, schema);
        }
        SendHeartbeat(env, info.ControllerId, worker, TRowVersion(10000, 0));
        runtime.WaitFor("GLOBAL commit", [&] { return bool(commit); }, TDuration::Seconds(30));

        // when
        env.SendAsync(info.ControllerId, new TEvService::TEvWorkerStatus(worker,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "write failed"));

        // then
        runtime.SimulateSleep(TDuration::Seconds(10));
        const auto state = DescribeReplication(env, info)->Get()->Record.GetState();
        UNIT_ASSERT_C(!state.HasError(), "A worker error during the DONE wait failed the replication: " << state.DebugString());
        UNIT_ASSERT_C(!state.HasDone(), "DONE did not wait for the GLOBAL commit in flight after a worker error");
        auto success = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>();
        success->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        runtime.Send(new IEventHandle(commit->Sender, env.GetSender(), success.Release(), 0, commit->Cookie));
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30)),
            "DONE did not stop the failed worker after the GLOBAL commit completed");
        SendWorkerStopped(env, info.ControllerId, worker);
        runtime.WaitFor("completed DONE", [&] {
            return DescribeReplication(env, info)->Get()->Record.GetState().HasDone();
        }, TDuration::Seconds(60));
        AssertDestinationWritable(env);
    }

    class TSecondDestinationGate {
        TTestActorRuntime& Runtime;
        bool Hold = true;
        TAutoPtr<IEventHandle> Held;
        TTestActorRuntime::TEventObserverHolder Observer;

    public:
        static constexpr ui64 TargetId = 2;

        explicit TSecondDestinationGate(TTestActorRuntime& runtime)
            : Runtime(runtime)
            , Observer(runtime.AddObserver([this](IEventHandle::TPtr& ev) {
                if (!Hold || !ev->HasEvent()) {
                    return;
                }
                const auto* result = dynamic_cast<TEvPrivate::TEvCreateDstResult*>(ev->GetBase());
                if (result && result->TargetId == TargetId) {
                    Held = std::move(ev);
                }
            }))
        {
        }

        void Wait() {
            Runtime.WaitFor("creation result of the second destination", [&] { return bool(Held); });
        }

        void Drop() {
            Held.Destroy();
        }

        void Deliver() {
            Hold = false;
            Runtime.Send(Held.Release());
        }
    };

    Y_UNIT_TEST(ShouldDetachDestinationWhenItsCreationResultArrivesAfterPauseAndDeferredDone) {
        // given
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TSecondDestinationGate gate(runtime);
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        gate.Wait();
        gate.Drop();
        env.Send<TEvService::TEvTxIdResult>(info.ControllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}));
        RequestPause(env, info, 143);
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30)),
            "PAUSE did not stop the worker");
        gate.Wait();
        const auto done = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, MakeDoneRequest(info, 144));
        UNIT_ASSERT_VALUES_EQUAL(done->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);

        // when
        gate.Deliver();

        // then
        runtime.SimulateSleep(TDuration::Seconds(1));
        SendWorkerStopped(env, info.ControllerId, worker);
        runtime.WaitFor("completed DONE", [&] {
            return DescribeReplication(env, info)->Get()->Record.GetState().HasDone();
        }, TDuration::Seconds(60));
        for (const auto* path : {"/Root/replica1", "/Root/replica2"}) {
            AssertDestinationMode(env, path, NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
        }
    }

    Y_UNIT_TEST(ShouldDetachPausedDestinationWhenControllerRestartsDuringDeferredDoneAfterPauseInterruptedCreation) {
        // given
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TSecondDestinationGate gate(runtime);
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        gate.Wait();
        gate.Drop();
        env.Send<TEvService::TEvTxIdResult>(info.ControllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}));
        RequestPause(env, info, 145);
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30)),
            "PAUSE did not stop the worker");
        gate.Wait();
        const auto done = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, MakeDoneRequest(info, 146));
        UNIT_ASSERT_VALUES_EQUAL(done->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        SendWorkerStopped(env, info.ControllerId, worker);
        runtime.WaitFor("removed worker", [&] {
            return !ReadWorkerHeartbeatStep(env, info.ControllerId, worker);
        }, TDuration::Seconds(10));
        const auto description = DescribeReplication(env, info);
        const auto& targets = description->Get()->Record.GetTargets();
        const auto paused = FindIf(targets, [&](const auto& target) { return target.GetId() == worker.TargetId(); });
        UNIT_ASSERT(paused != targets.end());
        const TWorkerId interrupted(worker.ReplicationId(), TSecondDestinationGate::TargetId, 0);
        UNIT_ASSERT(ReadPersistedDstState(runtime, info.ControllerId, interrupted) == TReplication::EDstState::Alter);
        NActors::TBlockEvents<TEvPrivate::TEvResumeDeferredAlter> resumes(runtime);

        // when
        RestartController(env, info.ControllerId);

        // then
        runtime.WaitFor("handled ALTER result of the interrupted destination", [&] {
            return ReadPersistedDstState(runtime, info.ControllerId, interrupted) == TReplication::EDstState::Done;
        }, TDuration::Seconds(20));
        UNIT_ASSERT_C(!resumes.empty(), "The restarted controller did not try to resume the deferred DONE");
        UNIT_ASSERT_C(!DescribeReplication(env, info)->Get()->Record.GetState().HasDone(),
            "The restarted controller completed DONE while the paused destination was still read-only");
        AssertDestinationMode(env, paused->GetDstPath(), NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        resumes.Stop().Unblock();
        runtime.WaitFor("completed DONE", [&] {
            return DescribeReplication(env, info)->Get()->Record.GetState().HasDone();
        }, TDuration::Seconds(30));
        AssertDestinationMode(env, paused->GetDstPath(), NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
    }

    Y_UNIT_TEST(ShouldDetachAllDestinationsWhenOneIsCreatedDuringDeferredDone) {
        // given
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TSecondDestinationGate gate(runtime);
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        gate.Wait();
        env.Send<TEvService::TEvTxIdResult>(info.ControllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}));
        const auto done = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, MakeDoneRequest(info, 136));
        UNIT_ASSERT_VALUES_EQUAL(done->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);

        // when
        gate.Deliver();

        // then
        runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT_C(!DescribeReplication(env, info)->Get()->Record.GetState().HasDone(),
            "DONE completed after detaching only the destination created during its wait");
        SendHeartbeat(env, info.ControllerId, worker, TRowVersion(10000, 0));
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(10)),
            "DONE did not stop the worker after all workers reported heartbeats");
        SendWorkerStopped(env, info.ControllerId, worker);
        runtime.WaitFor("completed DONE", [&] {
            return DescribeReplication(env, info)->Get()->Record.GetState().HasDone();
        }, TDuration::Seconds(60));
        for (const auto* path : {"/Root/replica1", "/Root/replica2"}) {
            AssertDestinationMode(env, path, NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
        }
    }

    Y_UNIT_TEST_TWIN(StreamLimiterCancellation, Create) {
        using TCancel = std::conditional_t<
            Create,
            TEvPrivate::TEvCancelCreateStream,
            TEvPrivate::TEvCancelDropStream>;
        using TAllow = std::conditional_t<
            Create,
            TEvPrivate::TEvAllowCreateStream,
            TEvPrivate::TEvAllowDropStream>;
        using TRequest = std::conditional_t<
            Create,
            TEvPrivate::TEvRequestCreateStream,
            TEvPrivate::TEvRequestDropStream>;
        using TResult = std::conditional_t<
            Create,
            TEvPrivate::TEvCreateStreamResult,
            TEvPrivate::TEvDropStreamResult>;
        TTestBasicRuntime runtime;
        TAppPrepare app;
        app.AddDomain(TDomainsInfo::TDomain::ConstructDomainWithExplicitTabletIds(
            "Root",
            TTestTxConfig::DomainUid,
            TTestTxConfig::SchemeShard,
            50,
            TVector<ui64>{},
            TVector<ui64>{},
            TVector<ui64>{TTestTxConfig::TxAllocator}).Release());
        app.AddHive(0);
        SetupTabletServices(runtime, &app);
        const auto sender = runtime.AllocateEdgeActor();
        auto& limits = *runtime.GetAppData().ReplicationConfig.MutableSchemeOperationLimits();
        limits.SetInflightCreateStreamLimit(1);
        limits.SetInflightDropStreamLimit(1);
        const ui64 controllerId = TTestTxConfig::TxTablet0;
        const auto instance = StartTestTablet(
            runtime,
            CreateTestTabletInfo(controllerId, TTabletTypes::ReplicationController),
            &CreateController);
        runtime.EnableScheduleForActor(instance);
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvTablet::EvRestored, 1);
        runtime.DispatchEvents(options);
        const auto controller = ResolveTablet(runtime, controllerId);
        const auto proxy = runtime.AllocateEdgeActor();
        THashSet<TActorId> requested;
        THashSet<TActorId> cancelled;
        THashMap<TActorId, ui32> grants;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (!ev->HasEvent()) {
                return;
            }
            if (ev->GetRecipientRewrite() == controller) {
                if (dynamic_cast<TRequest*>(ev->GetBase())) {
                    requested.insert(ev->Sender);
                }
                if (dynamic_cast<TCancel*>(ev->GetBase())) {
                    cancelled.insert(ev->Sender);
                }
            }
            if (ev->Sender == controller && dynamic_cast<TAllow*>(ev->GetBase())) {
                ++grants[ev->GetRecipientRewrite()];
            }
        });
        const auto start = [&](ui64 tid) {
            if constexpr (Create) {
                return runtime.Register(CreateStreamCreator({
                    .Parent = controller,
                    .Proxy = proxy,
                    .ReplicationId = 999,
                    .TargetId = tid,
                    .Config = std::make_shared<TTargetTable::TTableConfig>("/Root/table1", "/Root/replica1"),
                    .StreamName = "stream",
                    .StreamPath = "/Root/table1/stream",
                    .ConsumerName = "consumer",
                    .RetentionPeriod = TDuration::Hours(1),
                }));
            } else {
                return runtime.Register(CreateStreamRemover({
                    .Parent = controller,
                    .Proxy = proxy,
                    .ReplicationId = 999,
                    .TargetId = tid,
                    .Kind = TReplication::ETargetKind::Table,
                    .SrcPath = "/Root/table1",
                    .StreamName = "stream",
                }));
            }
        };
        const auto cancel = [&](const TActorId& actor) {
            runtime.Send(actor, sender, new TEvents::TEvPoison());
            runtime.WaitFor(
                "stream actor cancellation",
                [&] { return cancelled.contains(actor); },
                TDuration::Seconds(30));
        };
        const auto first = start(1);
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTableRequest>(proxy)->Sender, first);
        const auto queued = start(2);
        runtime.WaitFor(
            "queued stream permission request",
            [&] { return requested.contains(queued); },
            TDuration::Seconds(30));
        // Poison while waiting for permission, before the first actor releases it.
        cancel(queued);
        cancel(first);
        const auto replacement = start(3);
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTableRequest>(proxy)->Sender, replacement);
        UNIT_ASSERT_VALUES_EQUAL(grants[queued], 0);

        const auto next = start(4);
        // A duplicate cancellation or a late result belongs only to the old
        // actor. Neither may release the replacement's active permit.
        runtime.Send(controller, first, new TCancel());
        runtime.Send(
            controller,
            first,
            new TResult(
                999,
                1,
                NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues())));
        UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTableRequest>(proxy, TDuration::MilliSeconds(100)));
        UNIT_ASSERT_VALUES_EQUAL(grants[next], 0);
        cancel(replacement);
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTableRequest>(proxy)->Sender, next);
        cancel(next);
    }

    Y_UNIT_TEST(DropStreamLimiterIsReleasedWhileRetrying) {
        TTestBasicRuntime runtime;
        TAppPrepare app;
        app.AddDomain(TDomainsInfo::TDomain::ConstructDomainWithExplicitTabletIds(
            "Root",
            TTestTxConfig::DomainUid,
            TTestTxConfig::SchemeShard,
            50,
            TVector<ui64>{},
            TVector<ui64>{},
            TVector<ui64>{TTestTxConfig::TxAllocator}).Release());
        app.AddHive(0);
        SetupTabletServices(runtime, &app);
        runtime.GetAppData().ReplicationConfig.MutableSchemeOperationLimits()->SetInflightDropStreamLimit(1);
        const ui64 controllerId = TTestTxConfig::TxTablet0;
        const auto instance = StartTestTablet(
            runtime,
            CreateTestTabletInfo(controllerId, TTabletTypes::ReplicationController),
            &CreateController);
        runtime.EnableScheduleForActor(instance);
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvTablet::EvRestored, 1);
        runtime.DispatchEvents(options);
        const auto controller = ResolveTablet(runtime, controllerId);
        // Two replications on one controller: the first source is unavailable.
        const auto deadProxy = runtime.AllocateEdgeActor();
        const auto liveProxy = runtime.AllocateEdgeActor();
        const auto stuck = runtime.Register(CreateStreamRemover({
            .Parent = controller,
            .Proxy = deadProxy,
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/table1",
            .StreamName = "stream",
        }));
        runtime.EnableScheduleForActor(stuck);
        const auto failed = runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTableRequest>(deadProxy);
        const auto waiting = runtime.Register(CreateStreamRemover({
            .Parent = controller,
            .Proxy = liveProxy,
            .ReplicationId = 2,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/table2",
            .StreamName = "stream",
        }));
        runtime.EnableScheduleForActor(waiting);
        runtime.Send(IEventHandle::New(stuck, deadProxy, NActors::NewEvent<TEvYdbProxy::TEvAlterTableResponse>(
            NYdb::TStatus(NYdb::EStatus::UNAVAILABLE, {})), 0, failed->Cookie));
        const auto request = runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTableRequest>(liveProxy, TDuration::Seconds(5));
        UNIT_ASSERT_C(request, "A retrying remover must not hold the only drop-stream slot");
        UNIT_ASSERT_VALUES_EQUAL(request->Sender, waiting);
        // The stuck remover queues again and gets the slot once the other one is done.
        runtime.Send(IEventHandle::New(waiting, liveProxy, NActors::NewEvent<TEvYdbProxy::TEvAlterTableResponse>(
            NYdb::TStatus(NYdb::EStatus::SUCCESS, {})), 0, request->Cookie));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTableRequest>(deadProxy)->Sender, stuck);
    }

    void CredentialsDuringPausedStreamSetup(bool describeCapability) {
        TTestEnv env;
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().ReplicationConfig.SetInitialScan(false);
        runtime.GetAppData().ReplicationConfig.MutableSchemeOperationLimits()->SetInflightCreateStreamLimit(1);
        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        const auto createGate = runtime.Register(new TCreateCdcStreamRequestGate(txProxy, env.GetSender()));
        runtime.RegisterService(MakeTxProxyID(), createGate);
        const auto schemeCache = runtime.GetLocalServiceId(MakeSchemeCacheID());
        Y_DEFER {
            runtime.RegisterService(MakeTxProxyID(), txProxy);
            runtime.RegisterService(MakeSchemeCacheID(), schemeCache);
        };
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto info = StartReplication(env);
        auto createStream = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        runtime.RegisterService(MakeTxProxyID(), txProxy);

        TActorId describeGate;
        if (describeCapability) {
            describeGate = runtime.Register(new TDescribePathRequestGate(
                schemeCache,
                env.GetSender(),
                "/Root/table1"));
            runtime.RegisterService(MakeSchemeCacheID(), describeGate);
            // Commit source DDL, then hold the capability read that keeps the
            // target in Creating and returns before destination progress.
            runtime.Send(createStream->Forward(txProxy));
            UNIT_ASSERT_VALUES_EQUAL(
                runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
                TDescribePathRequestGate::RequestBlockedTag());
        }

        auto request = MakeAlterReplicationRequest(info, 112);
        request->Record.MutableConfig()->MutableSrcConnectionParams()->MutableOAuthToken()->SetToken("");
        const auto result = env.Send<TEvController::TEvAlterReplicationResult>(
            info.ControllerId,
            std::move(request));
        UNIT_ASSERT_VALUES_EQUAL(
            result->Get()->Record.GetStatus(),
            NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        if (describeCapability) {
            UNIT_ASSERT_VALUES_EQUAL(
                runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
                TDescribePathRequestGate::RequestBlockedTag());
            runtime.RegisterService(MakeSchemeCacheID(), schemeCache);
            env.SendAsync(
                describeGate,
                NActors::NewEvent<TEvents::TEvWakeup>(TDescribePathRequestGate::ReleaseRequestTag()));
        }

        const auto description = DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(description->Get()->Record.TargetsSize(), 1);
        const TWorkerId worker(1, description->Get()->Record.GetTargets(0).GetId(), 0);
        UNIT_ASSERT_C(
            WaitFor([&] {
                return ReadStreamSchemaChanges(env, info.ControllerId, worker).has_value();
            }),
            "Credential update stranded initial PAUSED source setup");
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasPaused());
        CompleteDestinationImport(env, info, worker.TargetId());

        if (!describeCapability) {
            // The old source request can still reach SchemeShard after the
            // refreshed actor has completed. It must not undo that completion.
            runtime.Send(createStream->Forward(txProxy));
        }

        auto resume = MakeAlterReplicationRequest(info, 113);
        resume->Record.MutableSwitchState()->MutableStandBy();
        const auto resumed = env.Send<TEvController::TEvAlterReplicationResult>(
            info.ControllerId,
            std::move(resume));
        UNIT_ASSERT_VALUES_EQUAL(
            resumed->Get()->Record.GetStatus(),
            NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(run->Get()->Record.GetWorker()), worker);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());
        AssertDestinationMode(
            env,
            "/Root/replica1",
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
    }

    Y_UNIT_TEST(CredentialsDuringPausedStreamCreation) {
        CredentialsDuringPausedStreamSetup(false);
    }

    Y_UNIT_TEST(CredentialsDuringPausedStreamCapabilityRead) {
        CredentialsDuringPausedStreamSetup(true);
    }

    void DoneDuringSourceSetup(bool restart, bool missingSecret) {
        TTestEnv env;
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().ReplicationConfig.SetInitialScan(false);
        runtime.GetAppData().ReplicationConfig.MutableSchemeOperationLimits()->SetInflightCreateStreamLimit(1);
        CreateSourceTable(env, "replica1");

        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(
            MakeTxProxyID(),
            runtime.Register(
                new TCreateCdcStreamRequestGate(txProxy, env.GetSender())));
        Y_DEFER {
            runtime.RegisterService(MakeTxProxyID(), txProxy);
        };
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto info = StartReplication(env);
        const auto createStream = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        runtime.RegisterService(MakeTxProxyID(), txProxy);

        const auto description = DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(description->Get()->Record.TargetsSize(), 1);
        const auto targetId = description->Get()->Record.GetTargets(0).GetId();
        const TString streamName = createStream->Get()->Record.GetTransaction().GetModifyScheme()
            .GetCreateCdcStream().GetStreamDescription().GetName();
        const auto readStream = [&] {
            const auto query = Sprintf(
                R"((
                (let key '('('ReplicationId (Uint64 '1)) '('TargetId (Uint64 '%lu))))
                (return (AsList (SetResult 'Stream (SelectRow 'SrcStreams key '('Name 'ConsumerName 'State)))))
            ))",
                targetId);
            const auto result = ReadControllerQuery(runtime, info.ControllerId, query);
            const auto& row = result.GetValue().GetStruct(0).GetOptional().GetOptional();
            UNIT_ASSERT_VALUES_EQUAL(
                row.GetStruct(2).GetOptional().GetUint32(),
                static_cast<ui32>(TReplication::EStreamState::Creating));
            return result.SerializeAsString();
        };
        const auto streamBefore = readStream();
        UNIT_ASSERT(streamBefore.Contains(streamName));
        UNIT_ASSERT(streamBefore.Contains("replicationConsumer"));

        const auto controllerGate = InstallControllerGate(
            env,
            info.ControllerId,
            [](THolder<IActor> actor, TActorId notify) {
                return new TDstAlterResultGate(std::move(actor), notify);
            });
        auto done = MakeDoneRequest(info, 114);
        if (missingSecret) {
            auto& credentials = *done->Record.MutableConfig()->MutableSrcConnectionParams()->MutableOAuthToken();
            credentials.ClearToken();
            credentials.SetTokenSecretName("unavailable-source-secret");
        }
        const auto altered = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(done));
        UNIT_ASSERT_VALUES_EQUAL(
            altered->Get()->Record.GetStatus(),
            NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(
            runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TDstAlterResultGate::Blocked);
        AssertDestinationWritable(env);

        const auto checkLateResults = [&](bool isDone) {
            for (const auto status : {NYdb::EStatus::SCHEME_ERROR, NYdb::EStatus::SUCCESS}) {
                env.SendAsync(
                    info.ControllerId,
                    NActors::NewEvent<TEvPrivate::TEvCreateStreamResult>(
                        1,
                        targetId,
                        NYdb::TStatus(status, NYdb::NIssue::TIssues())));
                UNIT_ASSERT_VALUES_EQUAL(DescribeReplication(env, info)->Get()->Record.GetState().HasDone(), isDone);
                UNIT_ASSERT_VALUES_EQUAL(readStream(), streamBefore);
            }
        };
        // Late failures must not interrupt pending DONE, and late successes must
        // not replace the unfinished stream metadata with Ready.
        checkLateResults(false);
        if (restart) {
            // Crash after DONE was persisted but before local cleanup completed.
            RestartController(env, info.ControllerId);
        } else {
            env.SendAsync(controllerGate, NActors::NewEvent<TEvents::TEvWakeup>(TDstAlterResultGate::Release));
        }
        AssertEventuallyDone(env, info);
        checkLateResults(true);
        RestartController(env, info.ControllerId);
        checkLateResults(true);

        // The submitted source DDL can still commit after DONE and restart.
        // A later DROP must use the retained name to remove that stream.
        runtime.Send(createStream->Forward(txProxy));
        UNIT_ASSERT_C(
            WaitFor([&] {
                return env.GetDescription("/Root/table1").GetPathDescription().GetTable().CdcStreamsSize() == 1;
            }),
            "Delayed source stream creation did not commit");
        const auto restored = env.Send<TEvController::TEvAlterReplicationResult>(
            info.ControllerId,
            MakeAlterReplicationRequest(info, 115));
        UNIT_ASSERT_VALUES_EQUAL(
            restored->Get()->Record.GetStatus(),
            NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        auto drop = MakeHolder<TEvController::TEvDropReplication>();
        info.PathId.ToProto(drop->Record.MutablePathId());
        drop->Record.MutableOperationId()->SetTxId(116);
        const auto dropped = env.Send<TEvController::TEvDropReplicationResult>(info.ControllerId, std::move(drop));
        UNIT_ASSERT(dropped->Get()->Record.GetStatus()
            == NKikimrReplication::TEvDropReplicationResult::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/table1").GetPathDescription().GetTable().CdcStreamsSize(), 0);
        AssertDestinationWritable(env);
    }

    Y_UNIT_TEST(DoneDuringSourceCreation) {
        DoneDuringSourceSetup(false, false);
    }

    Y_UNIT_TEST(DoneDuringSourceCreationAfterRestart) {
        DoneDuringSourceSetup(true, false);
    }

    Y_UNIT_TEST(DoneDuringSourceCreationWithMissingSecretAfterRestart) {
        DoneDuringSourceSetup(true, true);
    }

    Y_UNIT_TEST_TWIN(ImportedReplicaResumesAfterPause, RestartBeforeResume) {
        TTestEnv env;
        const auto pending = StartImportedReplication(env);
        const auto& info = pending.Info;
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable()
            .GetReplicationConfig().GetImportState(), NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);

        RequestPause(env, info, 106);
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        SendWorkerStopped(env, info.ControllerId, worker);
        WaitForPaused(env, info);
        if (RestartBeforeResume) {
            RestartController(env, info.ControllerId);
            env.SendAsync(info.ControllerId, new TEvService::TEvStatus());
        }

        auto resume = MakeAlterReplicationRequest(info, 107);
        resume->Record.MutableSwitchState()->MutableStandBy();
        const auto resumed = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(resume));
        UNIT_ASSERT_VALUES_EQUAL(resumed->Get()->Record.GetStatus(),
            NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        UNIT_ASSERT(WaitFor([&] {
            return DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy();
        }));
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/replica1"), pending.DstPathId);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable()
            .GetReplicationConfig().GetImportState(), NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
    }

    Y_UNIT_TEST(ShouldCommitGlobalWritesWhenReplicationResumesAfterPause) {
        // given
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});

        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        Y_DEFER {
            runtime.RegisterService(MakeTxProxyID(), txProxy);
        };

        const auto assignWriteTx = [&](ui64 step) {
            const auto assigned = env.Send<TEvService::TEvTxIdResult>(info.ControllerId,
                new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(step, 0)}));
            return assigned->Get()->Record.GetVersionTxIds(0).GetTxId();
        };
        const auto grabCommit = [&] {
            const auto commit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(
                env.GetSender(), TDuration::Seconds(30));
            UNIT_ASSERT_C(commit, "GLOBAL commit was not proposed");
            return commit;
        };

        const auto firstTxId = assignWriteTx(1);
        SendHeartbeat(env, info.ControllerId, worker, TRowVersion(10000, 0));
        const auto firstCommit = grabCommit();
        UNIT_ASSERT_VALUES_EQUAL(firstCommit->Get()->Record.GetTransaction().GetCommitWrites().GetWriteTxId(), firstTxId);
        auto success = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>();
        success->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        runtime.Send(new IEventHandle(firstCommit->Sender, env.GetSender(), success.Release(), 0, firstTxId));
        UNIT_ASSERT(WaitFor([&] {
            return DescribeReplication(env, info)->Get()->Record.GetTransactions().assigned_size() == 0;
        }));

        RequestPause(env, info, 701);
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30)));
        SendWorkerStopped(env, info.ControllerId, worker);
        WaitForPaused(env, info);
        RequestStandBy(env, info, 702);
        const auto restarted = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT(restarted);
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(restarted->Get()->Record.GetWorker()), worker);
        const auto secondTxId = assignWriteTx(10001);
        UNIT_ASSERT_VALUES_UNEQUAL(secondTxId, firstTxId);

        // when
        SendHeartbeat(env, info.ControllerId, worker, TRowVersion(20000, 0));

        // then
        const auto secondCommit = grabCommit();
        UNIT_ASSERT_VALUES_EQUAL(secondCommit->Get()->Record.GetTransaction().GetCommitWrites().GetWriteTxId(), secondTxId);
    }

    Y_UNIT_TEST(ShouldNotRestoreRemovedWorkerWhenControllerRestartsAfterPause) {
        // given
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartReplication(env);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        SendHeartbeat(env, info.ControllerId, worker, TRowVersion(10000, 0));
        DescribeReplication(env, info);
        UNIT_ASSERT(ReadWorkerHeartbeatStep(env, info.ControllerId, worker).has_value());
        RequestPause(env, info, 703);
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30)));
        SendWorkerStopped(env, info.ControllerId, worker);
        WaitForPaused(env, info);

        // when
        RestartController(env, info.ControllerId);

        // then
        UNIT_ASSERT_C(!ReadWorkerHeartbeatStep(env, info.ControllerId, worker).has_value(),
            "A worker removed during PAUSE was restored from its persisted row");
    }

    bool ReadPersistedWorkerSetComplete(TTestEnv& env, ui64 controllerId, const TWorkerId& worker) {
        const auto result = ReadControllerQuery(env.GetRuntime(), controllerId, Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (SetResult 'Target (SelectRow 'Targets key '('WorkerSetComplete)))))
        ))", worker.ReplicationId(), worker.TargetId()));
        const auto& row = result.GetValue().GetStruct(0).GetOptional();
        UNIT_ASSERT_C(row.HasOptional(), result.DebugString());
        const auto& column = row.GetOptional().GetStruct(0);
        return column.HasOptional() && column.GetOptional().GetBool();
    }

    class TCompleteWorkerSetHold {
    public:
        explicit TCompleteWorkerSetHold(TTestActorRuntime& runtime)
            : Runtime(runtime)
            , Observer(runtime.AddObserver([this](IEventHandle::TPtr& ev) {
                if (Blocking && ev->GetTypeRewrite() == TEvPrivate::TEvCompleteWorkerSet::EventType) {
                    Blocking = false;
                    Pending = std::move(ev);
                }
            }))
        {
        }

        void Release() {
            UNIT_ASSERT(Pending);
            Runtime.Send(Pending.Release());
        }

    private:
        TTestActorRuntime& Runtime;
        bool Blocking = true;
        TAutoPtr<IEventHandle> Pending;
        TTestActorRuntime::TEventObserverHolder Observer;
    };

    TWorkerId RejectWorkerRunDuringPause(TTestEnv& env, const TReplicationTestInfo& info) {
        auto& runtime = env.GetRuntime();
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        RequestPause(env, info, 704);
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30)));
        SendWorkerStopped(env, info.ControllerId, worker);
        WaitForPaused(env, info);

        auto rejected = MakeHolder<TEvService::TEvRunWorker>();
        worker.Serialize(*rejected->Record.MutableWorker());
        env.SendAsync(info.ControllerId, rejected.Release());
        DescribeReplication(env, info);
        UNIT_ASSERT_C(!ReadWorkerHeartbeatStep(env, info.ControllerId, worker).has_value(),
            "RunWorker was accepted while the replication is paused");
        return worker;
    }

    struct TReplacedRegistarEnv {
        TTestEnv Env;
        TCompleteWorkerSetHold OldCompletion;
        const TReplicationTestInfo Info;
        const TWorkerId Worker;
        bool HoldDescribe = true;
        TAutoPtr<IEventHandle> ReplacementDescribe;
        TTestActorRuntime::TEventObserverHolder DescribeObserver;

        TReplacedRegistarEnv()
            : Env(true, NTestHelpers::ERuntimeMode::Simulated)
            , OldCompletion(Env.GetRuntime())
            , Info(StartReplication(Env, 1, "root@builtin", true))
            , Worker(RejectWorkerRunDuringPause(Env, Info))
            , DescribeObserver(Env.GetRuntime().AddObserver([this](IEventHandle::TPtr& ev) {
                HoldReplacementDescribe(ev);
            }))
        {
            RequestStandBy(Env, Info, 705);
            Env.GetRuntime().WaitFor("replacement registrar topic description",
                [this] { return bool(ReplacementDescribe); }, TDuration::Seconds(30));
        }

        void HoldReplacementDescribe(IEventHandle::TPtr& ev) {
            if (!HoldDescribe || ev->GetTypeRewrite() != TEvYdbProxy::EvDescribeTopicResponse) {
                return;
            }
            auto* recipient = Env.GetRuntime().FindActor(ev->GetRecipientRewrite());
            if (recipient && recipient->GetActivityType()
                == NKikimrServices::TActivity::REPLICATION_CONTROLLER_TABLE_WORKER_REGISTAR)
            {
                HoldDescribe = false;
                ReplacementDescribe = std::move(ev);
            }
        }
    };

    Y_UNIT_TEST(ShouldNotCompleteWorkerSetWhenRegistarCompletesAfterPause) {
        // given
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        TCompleteWorkerSetHold completion(env.GetRuntime());
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto worker = RejectWorkerRunDuringPause(env, info);
        UNIT_ASSERT(!ReadPersistedWorkerSetComplete(env, info.ControllerId, worker));

        // when
        completion.Release();

        // then
        DescribeReplication(env, info);
        UNIT_ASSERT_C(!ReadPersistedWorkerSetComplete(env, info.ControllerId, worker),
            "CompleteWorkerSet after a rejected RunWorker marked the worker set complete");
    }

    Y_UNIT_TEST(ShouldCompleteWorkerSetWhenReplicationResumesAfterRejectedRunWorker) {
        // given
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TCompleteWorkerSetHold completion(runtime);
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto worker = RejectWorkerRunDuringPause(env, info);
        completion.Release();
        DescribeReplication(env, info);
        UNIT_ASSERT(!ReadPersistedWorkerSetComplete(env, info.ControllerId, worker));

        // when
        RequestStandBy(env, info, 705);

        // then
        const auto restarted = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT(restarted);
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(restarted->Get()->Record.GetWorker()), worker);
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadPersistedWorkerSetComplete(env, info.ControllerId, worker);
        }), "Worker set was not completed after the worker was registered again");
    }

    Y_UNIT_TEST(ShouldNotCompleteWorkerSetWhenReplacedRegistarCompletes) {
        // given
        TReplacedRegistarEnv env;

        // when
        env.OldCompletion.Release();

        // then
        DescribeReplication(env.Env, env.Info);
        UNIT_ASSERT_C(!ReadPersistedWorkerSetComplete(env.Env, env.Info.ControllerId, env.Worker),
            "A completion from the replaced registrar marked the worker set complete");
        UNIT_ASSERT(!ReadWorkerHeartbeatStep(env.Env, env.Info.ControllerId, env.Worker).has_value());
    }

    Y_UNIT_TEST(ShouldCompleteWorkerSetWhenReplacementRegistarRegistersWorkerAfterReplacedRegistarCompletes) {
        // given
        TReplacedRegistarEnv env;
        auto& runtime = env.Env.GetRuntime();
        env.OldCompletion.Release();
        DescribeReplication(env.Env, env.Info);

        // when
        runtime.Send(env.ReplacementDescribe.Release());

        // then
        const auto registered = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.Env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT(registered);
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(registered->Get()->Record.GetWorker()), env.Worker);
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadPersistedWorkerSetComplete(env.Env, env.Info.ControllerId, env.Worker);
        }), "The replacement registrar did not complete the worker set");
        UNIT_ASSERT(ReadWorkerHeartbeatStep(env.Env, env.Info.ControllerId, env.Worker).has_value());
    }

    Y_UNIT_TEST(ShouldCompleteWorkerSetWhenDeferredPauseRecoversReplicationAfterRejectedCompletion) {
        // given
        TTestEnv env;
        auto& runtime = env.GetRuntime();
        const auto info = StartReplication(env, 2);
        const auto workers = AttachWorkersOfTwoTargets(env, info);
        const auto barrierWorker = workers.first;
        const auto rejectedWorker = workers.second;
        RequestPause(env, info, 706);
        for (ui32 i = 0; i < 2; ++i) {
            const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30));
            UNIT_ASSERT(stop);
            SendWorkerStopped(env, info.ControllerId, TWorkerId::Parse(stop->Get()->Record.GetWorker()));
        }
        WaitForPaused(env, info);
        const auto controller = InstallControllerGate(env, info.ControllerId,
            [targetId = rejectedWorker.TargetId()](THolder<IActor> actor, TActorId notify) {
                return new TCompleteWorkerSetGate(std::move(actor), targetId, notify);
            });
        RequestStandBy(env, info, 707);
        for (ui32 i = 0; i < 2; ++i) {
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender(), TDuration::Seconds(30)));
        }
        const auto blocked = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT(blocked);
        UNIT_ASSERT_VALUES_EQUAL(blocked->Get()->Tag, TCompleteWorkerSetGate::Blocked);
        AttachWorkers(env, info.ControllerId, {barrierWorker, rejectedWorker});
        UNIT_ASSERT(WaitFor([&] {
            return ReadPersistedWorkerSetComplete(env, info.ControllerId, barrierWorker);
        }, 300));
        const auto schema = MakeSchemaChange();
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(barrierWorker, schema));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender(), TDuration::Seconds(30)));
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(barrierWorker, schema, true));
        const auto applied = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT(applied && applied->Get()->Record.GetApplied());
        env.SendAsync(info.ControllerId, new TEvService::TEvWorkerStatus(barrierWorker,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "reader failed"));
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TCompleteWorkerSetGate::Release));
        const auto released = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT(released);
        UNIT_ASSERT_VALUES_EQUAL(released->Get()->Tag, TCompleteWorkerSetGate::Released);
        DescribeReplication(env, info);
        UNIT_ASSERT(!ReadPersistedWorkerSetComplete(env, info.ControllerId, rejectedWorker));

        // when
        RequestPause(env, info, 708);

        // then
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadPersistedWorkerSetComplete(env, info.ControllerId, rejectedWorker);
        }, 300), "A worker set rejected during Error was not registered again after the replication recovered");
    }

    Y_UNIT_TEST(ShouldRegisterRejectedWorkerWhenDeferredPauseRecoversReplicationBeforeCompletion) {
        // given
        TTestEnv env;
        auto& runtime = env.GetRuntime();
        const auto info = StartReplication(env, 2);
        const auto workers = AttachWorkersOfTwoTargets(env, info);
        const auto barrierWorker = workers.first;
        const auto rejectedWorker = workers.second;
        RequestPause(env, info, 709);
        for (ui32 i = 0; i < 2; ++i) {
            const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30));
            UNIT_ASSERT(stop);
            SendWorkerStopped(env, info.ControllerId, TWorkerId::Parse(stop->Get()->Record.GetWorker()));
        }
        WaitForPaused(env, info);
        InstallControllerGate(env, info.ControllerId,
            [targetId = rejectedWorker.TargetId()](THolder<IActor> actor, TActorId notify) {
                return new TCompleteWorkerSetGate(std::move(actor), targetId, notify);
            });
        const auto controller = InstallControllerGate(env, info.ControllerId,
            [targetId = rejectedWorker.TargetId()](THolder<IActor> actor, TActorId notify) {
                return new TRunWorkerGate(std::move(actor), targetId, notify);
            });
        RequestStandBy(env, info, 710);
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender(), TDuration::Seconds(30)));
        const auto blockedRun = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT(blockedRun);
        UNIT_ASSERT_VALUES_EQUAL(blockedRun->Get()->Tag, TRunWorkerGate::Blocked);
        const auto blockedCompletion = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT(blockedCompletion);
        UNIT_ASSERT_VALUES_EQUAL(blockedCompletion->Get()->Tag, TCompleteWorkerSetGate::Blocked);
        AttachWorkers(env, info.ControllerId, {barrierWorker});
        UNIT_ASSERT(WaitFor([&] {
            return ReadPersistedWorkerSetComplete(env, info.ControllerId, barrierWorker);
        }, 300));
        const auto schema = MakeSchemaChange();
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(barrierWorker, schema));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender(), TDuration::Seconds(30)));
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(barrierWorker, schema, true));
        const auto applied = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT(applied && applied->Get()->Record.GetApplied());
        env.SendAsync(info.ControllerId, new TEvService::TEvWorkerStatus(barrierWorker,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "reader failed"));
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TRunWorkerGate::Release));
        const auto releasedRun = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT(releasedRun);
        UNIT_ASSERT_VALUES_EQUAL(releasedRun->Get()->Tag, TRunWorkerGate::Released);
        DescribeReplication(env, info);
        UNIT_ASSERT(!ReadWorkerHeartbeatStep(env, info.ControllerId, rejectedWorker).has_value());
        RequestPause(env, info, 711);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        // when
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TCompleteWorkerSetGate::Release));

        // then
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadPersistedWorkerSetComplete(env, info.ControllerId, rejectedWorker);
        }, 300), "The worker set was not completed after its rejected worker was registered again");
        UNIT_ASSERT_C(ReadWorkerHeartbeatStep(env, info.ControllerId, rejectedWorker).has_value(),
            "The worker set was completed without the worker whose RunWorker was rejected");
    }

    Y_UNIT_TEST(DoneAfterDestinationNameConflict) {
        for (const auto status : {NKikimrScheme::StatusPathDoesNotExist,
                NKikimrScheme::StatusSuccess, NKikimrScheme::StatusSchemeError}) {
            TTestActorRuntime runtime;
            runtime.Initialize(TAppPrepare().Unwrap());
            const auto parent = runtime.AllocateEdgeActor();
            const auto allocator = runtime.AllocateEdgeActor();
            const auto pipeCache = runtime.AllocateEdgeActor();
            runtime.RegisterService(MakeTxProxyID(), allocator);
            const TPathId pathId(1, 2);
            const auto alterer = runtime.Register(CreateDstAlterer({
                .Parent = parent,
                .SchemeShardId = pathId.OwnerId,
                .ReplicationId = 1,
                .TargetId = 1,
                .Kind = TReplication::ETargetKind::Table,
                .DstPathId = pathId,
                .DesiredState = TReplication::EState::Done,
            }));

            runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(allocator);
            NTxProxy::TTxProxyServices services;
            services.LeaderPipeCache = pipeCache;
            runtime.Send(alterer, allocator,
                new TEvTxUserProxy::TEvAllocateTxIdResult(100, services, {}));
            const auto alter = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
            UNIT_ASSERT_VALUES_EQUAL(alter->Get()->Ev->Type(),
                NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType);
            const TString error = "path is empty";
            runtime.Send(alterer, pipeCache,
                new NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult(
                    NKikimrScheme::StatusNameConflict, 100, pathId.OwnerId, error));

            const auto describe = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
            UNIT_ASSERT_VALUES_EQUAL(describe->Get()->Ev->Type(),
                NSchemeShard::TEvSchemeShard::TEvDescribeScheme::EventType);
            const auto& request = static_cast<NSchemeShard::TEvSchemeShard::TEvDescribeScheme*>(
                describe->Get()->Ev.Get())->Record;
            UNIT_ASSERT_VALUES_EQUAL(request.GetSchemeshardId(), pathId.OwnerId);
            UNIT_ASSERT_VALUES_EQUAL(request.GetPathId(), pathId.LocalPathId);
            auto description = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            description->Record.SetStatus(status);
            runtime.Send(alterer, pipeCache, description.Release());

            const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvAlterDstResult>(parent);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->IsSuccess(),
                status == NKikimrScheme::StatusPathDoesNotExist);
            if (!result->Get()->IsSuccess()) {
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusNameConflict);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Error, error);
            }
        }
    }

}

Y_UNIT_TEST_SUITE(SchemaChangeBarrier) {
    using namespace NTestHelpers;

    Y_UNIT_TEST(AddSyncIndexCreatesWriteOnlyReplicaAndReconcilesAfterCompletion) {
        const auto schema = MakeSyncIndexSchemaChange();
        TSchemaAltererTestEnv env(schema, 100, true, true);

        env.ReplyMatchingDescription();
        const auto transaction = env.GrabAlter();
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(transaction.GetOperationType()),
            static_cast<int>(NKikimrSchemeOp::ESchemeOpCreateIndexBuild));
        UNIT_ASSERT(transaction.GetInternal());
        UNIT_ASSERT(transaction.GetInitiateIndexBuild().GetForReplication());
        UNIT_ASSERT_VALUES_EQUAL(transaction.GetInitiateIndexBuild().GetTable(), "/Root/replica1");
        UNIT_ASSERT_VALUES_EQUAL(transaction.GetInitiateIndexBuild().GetIndex().GetName(), "by_value");

        env.CompleteAlter(100);
        env.ReplyMatchingDescription(false, true);
        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
        UNIT_ASSERT(result->Get()->IsSuccess());
        UNIT_ASSERT(!result->Get()->StoppedBeforeTableChange);
        env.ExpectUnlink();
    }

    Y_UNIT_TEST(DropIndexUsesInternalDdlAndReconcilesAfterCompletion) {
        auto schema = MakeSchemaChange(100, 10, 2, false);
        schema.MutableIndexes();
        TSchemaAltererTestEnv env(schema, 100, true);

        env.ReplyMatchingDescription(false, true);
        const auto transaction = env.GrabAlter();
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(transaction.GetOperationType()),
            static_cast<int>(NKikimrSchemeOp::ESchemeOpDropIndex));
        UNIT_ASSERT(transaction.GetInternal());
        UNIT_ASSERT_VALUES_EQUAL(transaction.GetWorkingDir(), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(transaction.GetDropIndex().GetTableName(), "replica1");
        UNIT_ASSERT_VALUES_EQUAL(transaction.GetDropIndex().GetIndexName(), "by_value");

        env.CompleteAlter(100);
        env.ReplyMatchingDescription();
        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
        UNIT_ASSERT(result->Get()->IsSuccess());
        UNIT_ASSERT(!result->Get()->StoppedBeforeTableChange);
        env.ExpectUnlink();
    }

    Y_UNIT_TEST(LegacySchemaSnapshotPreservesIndexes) {
        TSchemaAltererTestEnv env(MakeSchemaChange(100, 10, 2, false), 100);

        env.ReplyMatchingDescription(false, true);
        const auto subscription = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(subscription->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);

        env.Runtime.Send(env.Alterer, env.Parent, new TEvents::TEvPoison());
        env.ExpectUnlink();
    }

    Y_UNIT_TEST(IndexMetadataPreservesColumnStopBeforeTableChange) {
        auto schema = MakeFamilySchemaChange("ssd");
        schema.MutableIndexes();
        TSchemaAltererTestEnv env(schema, 100, true);

        env.ReplyMatchingDescription();
        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
        UNIT_ASSERT(result->Get()->IsSuccess());
        UNIT_ASSERT(result->Get()->StoppedBeforeTableChange);
        env.ExpectUnlink();
    }

    Y_UNIT_TEST(IndexMetadataPreservesInitialIndexFiltering) {
        for (const TString type : {"GlobalAsync", "GlobalSync"}) {
            auto schema = MakeSchemaChange(100, 10, 2, false);
            auto* index = schema.MutableIndexes()->AddItems();
            index->SetName("by_value");
            index->SetType(type);
            index->AddIndexColumns("value");
            TSchemaAltererTestEnv env(schema, 100);
            env.Runtime.GetAppData().FeatureFlags.SetEnableAsyncIndexReplication(false);
            env.Runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationRowSyncIndex(true);

            env.ReplyMatchingDescription();
            if (type == "GlobalSync") {
                // A sync index is added under ROW too: it is built for replication.
                const auto transaction = env.GrabAlter();
                UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(transaction.GetOperationType()),
                    static_cast<int>(NKikimrSchemeOp::ESchemeOpCreateIndexBuild));
                env.CompleteAlter(100);
                env.ReplyMatchingDescription(false, true);
                const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
                UNIT_ASSERT(result->Get()->IsSuccess());
            } else {
                const auto subscription = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
                UNIT_ASSERT_VALUES_EQUAL(subscription->Get()->Ev->Type(),
                    NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);

                env.CompleteAlter(100);
                env.ReplyMatchingDescription();
                const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
                UNIT_ASSERT(result->Get()->IsSuccess());
            }

            env.ExpectUnlink();
        }
    }

    Y_UNIT_TEST(ShouldAcceptSchemaChangeReportWhenVectorIndexKeyColumnIsAlsoDataColumn) {
        // given
        TTestEnv env(MakeIndexReplicationFlags(), true, NTestHelpers::ERuntimeMode::Simulated);
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto worker = TWorkerId::Parse(env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender())
            ->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        auto schema = MakeSchemaChange(100, 10, 2, false);
        auto& index = *schema.MutableIndexes()->AddItems();
        index.SetName("by_value");
        index.SetType("GlobalVectorKmeansTree");
        index.AddIndexColumns("value");
        index.AddDataColumns("value");

        // when
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema));

        // then
        const auto result = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(
            env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT_C(result, "Controller dropped the schema change report");
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(result->Get()->Record.GetWorker()), worker);
    }

    Y_UNIT_TEST(ShouldWarnAboutSourceIndexWhenDestinationDoesNotReplicateIt) {
        // given
        TTestEnv env(MakeIndexReplicationFlags(), true, NTestHelpers::ERuntimeMode::Simulated);
        const auto info = StartReplication(env);
        const auto worker = TWorkerId::Parse(env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender())
            ->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});

        // when
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, MakeVectorIndexSchemaChange()));

        // then
        const auto released = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(
            env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT_C(released, "Controller did not release the worker");
        const auto description = DescribeReplication(env, info);
        const auto& record = description->Get()->Record;
        UNIT_ASSERT_C(record.GetState().HasStandBy(), record.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(record.GetTargets(0).IssuesSize(), 1, record.ShortDebugString());
        const auto& issue = record.GetTargets(0).GetIssues(0);
        UNIT_ASSERT_VALUES_EQUAL(issue.severity(), static_cast<ui32>(NYdb::NIssue::ESeverity::Warning));
        UNIT_ASSERT_STRING_CONTAINS(issue.message(), "by_vector");
    }

    Y_UNIT_TEST(ShouldKeepSourceIndexWarningWhenControllerRestarts) {
        // given
        TTestEnv env(MakeIndexReplicationFlags(), true, NTestHelpers::ERuntimeMode::Simulated);
        const auto info = StartReplication(env);
        const auto worker = TWorkerId::Parse(env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender())
            ->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        const auto schema = MakeVectorIndexSchemaChange();
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, worker, schema);

        // when
        RestartController(env, info.ControllerId);

        // then
        const auto description = DescribeReplication(env, info);
        const auto& target = description->Get()->Record.GetTargets(0);
        UNIT_ASSERT_VALUES_EQUAL_C(target.IssuesSize(), 1, target.ShortDebugString());
        UNIT_ASSERT_STRING_CONTAINS(target.GetIssues(0).message(), "by_vector");
    }

    Y_UNIT_TEST(ShouldKeepSourceIndexWarningWhenSchemaChangeHasNoIndexMetadata) {
        // given
        TTestEnv env(MakeIndexReplicationFlags(), true, NTestHelpers::ERuntimeMode::Simulated);
        const auto info = StartReplication(env);
        const auto worker = TWorkerId::Parse(env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender())
            ->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        const auto withIndex = MakeVectorIndexSchemaChange();
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, withIndex));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, worker, withIndex);
        UNIT_ASSERT_VALUES_EQUAL(DescribeReplication(env, info)->Get()->Record.GetTargets(0).IssuesSize(), 1);
        const auto withoutIndexMetadata = MakeSchemaChange(200, 20, 3, false);

        // when
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, withoutIndexMetadata));

        // then
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        const auto description = DescribeReplication(env, info);
        const auto& target = description->Get()->Record.GetTargets(0);
        UNIT_ASSERT_VALUES_EQUAL_C(target.IssuesSize(), 1, target.ShortDebugString());
        UNIT_ASSERT_STRING_CONTAINS(target.GetIssues(0).message(), "by_vector");
    }

    Y_UNIT_TEST(ShouldClearSourceIndexWarningWhenSchemaChangeNoLongerListsIndex) {
        // given
        TTestEnv env(MakeIndexReplicationFlags(), true, NTestHelpers::ERuntimeMode::Simulated);
        const auto info = StartReplication(env);
        const auto worker = TWorkerId::Parse(env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender())
            ->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        const auto withIndex = MakeVectorIndexSchemaChange();
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, withIndex));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, worker, withIndex);
        UNIT_ASSERT_VALUES_EQUAL(DescribeReplication(env, info)->Get()->Record.GetTargets(0).IssuesSize(), 1);
        auto withoutIndex = MakeSchemaChange(200, 20, 3, false);
        withoutIndex.MutableIndexes();

        // when
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, withoutIndex));

        // then
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        const auto description = DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL_C(description->Get()->Record.GetTargets(0).IssuesSize(), 0,
            description->Get()->Record.ShortDebugString());
    }

    Y_UNIT_TEST(ReportsAddedIndexesThatAreNotFollowed) {
        auto schema = MakeSchemaChange(100, 10, 2, false);
        for (const auto& [name, type] : {std::pair{"by_vector", "GlobalVectorKmeansTree"}, {"by_async", "GlobalAsync"}}) {
            auto* index = schema.MutableIndexes()->AddItems();
            index->SetName(name);
            index->SetType(type);
            index->AddIndexColumns("value");
        }
        TSchemaAltererTestEnv env(schema, 100);
        env.Runtime.GetAppData().FeatureFlags.SetEnableAsyncIndexReplication(false);

        env.ReplyMatchingDescription();
        const auto subscription = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(subscription->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);
        env.CompleteAlter(100);
        env.ReplyMatchingDescription();
        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
        UNIT_ASSERT(result->Get()->IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", result->Get()->NotReplicatedIndexes),
            "by_async (Async index replication is not enabled),by_vector (ADD INDEX of type GlobalVectorKmeansTree is not replicated)");
        env.ExpectUnlink();
    }

    Y_UNIT_TEST(AddedUnsupportedIndexFailsOnlyWithoutSchemaSync) {
        for (const TString type : {"GlobalUnique", "GlobalAsync", "GlobalSync"}) {
            for (const bool schemaSync : {false, true}) {
                auto schema = MakeSchemaChange(100, 10, 2, false);
                auto* index = schema.MutableIndexes()->AddItems();
                index->SetName("by_value");
                index->SetType(type);
                index->AddIndexColumns("value");
                TSchemaAltererTestEnv env(schema, 100, false, false, schemaSync, true);

                env.ReplyMatchingDescription();
                if (schemaSync) {
                    const auto subscription = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
                    UNIT_ASSERT_VALUES_EQUAL(subscription->Get()->Ev->Type(),
                        NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);
                    env.CompleteAlter(100);
                    env.ReplyMatchingDescription();
                }
                const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
                UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->IsSuccess(), schemaSync, type << ": " << result->Get()->Error);
                if (schemaSync) {
                    const TString reason = type == "GlobalSync" ? "ADD SYNC INDEX replication requires global consistency"
                        : type == "GlobalAsync" && !env.Runtime.GetAppData().FeatureFlags.GetEnableAsyncIndexReplication()
                            ? "Async index replication is not enabled"
                            : TString(TStringBuilder() << "ADD INDEX of type " << type << " is not replicated");
                    UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", result->Get()->NotReplicatedIndexes), "by_value (" + reason + ")");
                } else {
                    UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, type == "GlobalSync"
                        ? "ADD SYNC INDEX replication requires global consistency"
                        : "ADD INDEX replication is not supported: by_value");
                }
                env.ExpectUnlink();
            }
        }
    }

    Y_UNIT_TEST(AddedUnsupportedIndexFailsUnderStrictPolicy) {
        for (const TString type : {"GlobalUnique", "GlobalAsync", "GlobalSync"}) {
            auto schema = MakeSchemaChange(100, 10, 2, false);
            auto* index = schema.MutableIndexes()->AddItems();
            index->SetName("by_value");
            index->SetType(type);
            index->AddIndexColumns("value");
            TSchemaAltererTestEnv env(schema, 100, false, false, true, true);
            env.Runtime.GetAppData().ReplicationConfig.SetSchemaSyncErrorPolicy(
                NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_REPLICATION);

            env.ReplyMatchingDescription();
            const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
            UNIT_ASSERT_C(!result->Get()->IsSuccess(), type);
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, type == "GlobalSync"
                ? "ADD SYNC INDEX replication requires global consistency"
                : "ADD INDEX replication is not supported: by_value");
            env.ExpectUnlink();
        }
    }

    Y_UNIT_TEST(AddedSyncIndexIsBuiltUnderSchemaSyncWithRowSyncIndex) {
        auto schema = MakeSchemaChange(100, 10, 2, false);
        auto* index = schema.MutableIndexes()->AddItems();
        index->SetName("by_value");
        index->SetType("GlobalSync");
        index->AddIndexColumns("value");
        TSchemaAltererTestEnv env(schema, 0, false, false, true);
        env.Runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationRowSyncIndex(true);

        env.ReplyMatchingDescription();
        env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterTxId>(env.Parent);
        env.Runtime.Send(env.Alterer, env.Parent, new TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved(1));
        const auto transaction = env.GrabAlter();
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(transaction.GetOperationType()),
            static_cast<int>(NKikimrSchemeOp::ESchemeOpCreateIndexBuild));
        env.CompleteAlter(1);
        env.ReplyMatchingDescription(false, true);
        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        UNIT_ASSERT(result->Get()->NotReplicatedIndexes.empty());
        env.ExpectUnlink();
    }

    // Skipped while the row sync index flag was off: a later column add must not fail on it.
    Y_UNIT_TEST(SkippedSyncIndexDoesNotBlockColumnAddAfterFlagOn) {
        auto schema = MakeSchemaChange(100, 10, 3);
        auto* index = schema.MutableIndexes()->AddItems();
        index->SetName("by_value");
        index->SetType("GlobalSync");
        index->AddIndexColumns("value");
        TSchemaAltererTestEnv env(schema, 100, false, false, true);
        env.Runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationRowSyncIndex(true);

        env.ReplyMatchingDescription(false, false, true);
        const auto transaction = env.GrabAlter();
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(transaction.GetOperationType()),
            static_cast<int>(NKikimrSchemeOp::ESchemeOpAlterTable));
        UNIT_ASSERT_VALUES_EQUAL(transaction.GetAlterTable().ColumnsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(transaction.GetAlterTable().GetColumns(0).GetName(), "extra");
        env.CompleteAlter(100);
        env.ReplyMatchingDescription();
        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", result->Get()->NotReplicatedIndexes),
            "by_value (ADD SYNC INDEX combined with other schema changes is not replicated)");
        env.ExpectUnlink();
    }

    // Restarted after SchemeShard published a column whose tx is in flight; the index was deferred.
    Y_UNIT_TEST_TWIN(RecoveredTxIdDoesNotProposeSyncIndexBuild, IndexBuilt) {
        constexpr ui64 dstAlterTxId = 100;
        auto schema = MakeSchemaChange(100, 10, 3);
        auto* index = schema.MutableIndexes()->AddItems();
        index->SetName("by_value");
        index->SetType("GlobalSync");
        index->AddIndexColumns("value");
        TSchemaAltererTestEnv env(schema, dstAlterTxId, false, false, true, false, {"by_value"});
        env.Runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationRowSyncIndex(true);

        env.ReplyMatchingDescription();
        const auto subscription = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(subscription->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion*>(
            subscription->Get()->Ev.Get())->Record.GetTxId(), dstAlterTxId);

        env.CompleteAlter(dstAlterTxId);
        env.ReplyMatchingDescription(false, IndexBuilt);
        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->DstAlterTxId, dstAlterTxId);
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", result->Get()->NotReplicatedIndexes), IndexBuilt ? ""
            : "by_value (ADD SYNC INDEX was left out of an earlier schema change)");
        env.ExpectUnlink();
    }

    // A sync index not recorded as skipped is built after the recovered tx, under a fresh id.
    Y_UNIT_TEST(RecoveredTxIdBuildsUnrecordedSyncIndexUnderFreshTxId) {
        constexpr ui64 dstAlterTxId = 100;
        auto schema = MakeSchemaChange(100, 10, 2, false);
        auto* index = schema.MutableIndexes()->AddItems();
        index->SetName("by_value");
        index->SetType("GlobalSync");
        index->AddIndexColumns("value");
        TSchemaAltererTestEnv env(schema, dstAlterTxId, false, false, true);
        env.Runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationRowSyncIndex(true);

        env.ReplyMatchingDescription();
        const auto subscription = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(subscription->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);
        env.CompleteAlter(dstAlterTxId);
        env.ReplyMatchingDescription();

        const auto save = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterTxId>(env.Parent);
        UNIT_ASSERT_VALUES_EQUAL(save->Get()->TxId, dstAlterTxId + 1);
        UNIT_ASSERT_VALUES_EQUAL(save->Get()->ReplacedTxId, dstAlterTxId);
        env.Runtime.Send(env.Alterer, env.Parent, new TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved(dstAlterTxId + 1));
        const auto proposal = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
        const auto* modify = static_cast<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction*>(proposal->Get()->Ev.Get());
        UNIT_ASSERT_VALUES_EQUAL(modify->Record.GetTxId(), dstAlterTxId + 1);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(modify->Record.GetTransaction(0).GetOperationType()),
            static_cast<int>(NKikimrSchemeOp::ESchemeOpCreateIndexBuild));

        // the proposal reply is lost; the retry sees the index while the build tx may still be running
        env.Runtime.Send(env.Alterer, env.PipeCache,
            new TEvPipeCache::TEvDeliveryProblem(env.DstPathId.OwnerId, false));
        env.Runtime.Send(env.Alterer, env.Parent, NActors::NewEvent<TEvents::TEvWakeup>());
        env.Runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(env.Allocator);
        NTxProxy::TTxProxyServices services;
        services.LeaderPipeCache = env.PipeCache;
        env.Runtime.Send(env.Alterer, env.Allocator,
            new TEvTxUserProxy::TEvAllocateTxIdResult(dstAlterTxId + 2, services, {}));
        env.ReplyMatchingDescription(false, true);
        TAutoPtr<IEventHandle> handle;
        const auto [subscription2, early] = env.Runtime.GrabEdgeEvents<TEvPipeCache::TEvForward,
            TEvPrivate::TEvSchemaChangeDstAlterResult>(handle);
        UNIT_ASSERT_C(!early, "workers released before build tx " << dstAlterTxId + 1 << " completed");
        UNIT_ASSERT_VALUES_EQUAL(subscription2->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion*>(
            subscription2->Ev.Get())->Record.GetTxId(), dstAlterTxId + 1);

        env.CompleteAlter(dstAlterTxId + 1);
        env.ReplyMatchingDescription(false, true);
        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->DstAlterTxId, dstAlterTxId + 1);
        UNIT_ASSERT(result->Get()->NotReplicatedIndexes.empty());
        env.ExpectUnlink();
    }

    // Skipped before the flag, then selected for build: a restart before its proposal must not skip it.
    Y_UNIT_TEST(RecoveredUnproposedBuildOfRecordedSyncIndexIsBuilt) {
        auto schema = MakeSchemaChange(100, 10, 2, false);
        for (const auto& [name, type] : {std::pair{"by_value", "GlobalSync"}, {"by_unique", "GlobalUnique"}}) {
            auto* index = schema.MutableIndexes()->AddItems();
            index->SetName(name);
            index->SetType(type);
            index->AddIndexColumns("value");
        }

        ui64 dstAlterTxId = 0;
        TString buildIndex;
        {
            TSchemaAltererTestEnv env(schema, 0, false, false, true, false, {"by_value"});
            env.Runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationRowSyncIndex(true);
            env.ReplyMatchingDescription();
            const auto save = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterTxId>(env.Parent);
            dstAlterTxId = save->Get()->TxId;
            buildIndex = save->Get()->BuildIndex;
            UNIT_ASSERT_VALUES_EQUAL(buildIndex, "by_value");
            // the controller restarts here: the id is saved, the build was never proposed
        }

        TSchemaAltererTestEnv env(schema, dstAlterTxId, false, false, true, false, {"by_value"}, buildIndex);
        env.Runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationRowSyncIndex(true);
        env.ReplyMatchingDescription();
        const auto subscription = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(subscription->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);
        env.CompleteAlter(dstAlterTxId);
        env.ReplyMatchingDescription();

        TAutoPtr<IEventHandle> handle;
        const auto [save, early] = env.Runtime.GrabEdgeEvents<TEvPrivate::TEvSchemaChangeDstAlterTxId,
            TEvPrivate::TEvSchemaChangeDstAlterResult>(handle);
        UNIT_ASSERT_C(!early, "barrier finished without the index, not replicated: "
            << JoinSeq(",", early->NotReplicatedIndexes));
        UNIT_ASSERT_VALUES_EQUAL(save->TxId, dstAlterTxId + 1);
        UNIT_ASSERT_VALUES_EQUAL(save->ReplacedTxId, dstAlterTxId);
        env.Runtime.Send(env.Alterer, env.Parent, new TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved(dstAlterTxId + 1));
        const auto transaction = env.GrabAlter();
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(transaction.GetOperationType()),
            static_cast<int>(NKikimrSchemeOp::ESchemeOpCreateIndexBuild));
        UNIT_ASSERT_VALUES_EQUAL(transaction.GetInitiateIndexBuild().GetIndex().GetName(), "by_value");

        env.CompleteAlter(dstAlterTxId + 1);
        env.ReplyMatchingDescription(false, true);
        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", result->Get()->NotReplicatedIndexes),
            "by_unique (ADD INDEX of type GlobalUnique is not replicated)");
        env.ExpectUnlink();
    }

    // Restarted after the recorded index's build became visible: the other sync index stays deferred.
    Y_UNIT_TEST(RecoveredVisibleBuildDefersOtherSyncIndex) {
        constexpr ui64 dstAlterTxId = 100;
        auto schema = MakeSchemaChange(100, 10, 2, false);
        for (const TString name : {"by_value", "by_other"}) {
            auto* index = schema.MutableIndexes()->AddItems();
            index->SetName(name);
            index->SetType("GlobalSync");
            index->AddIndexColumns("value");
        }
        TSchemaAltererTestEnv env(schema, dstAlterTxId, false, false, true, false, {"by_value"}, "by_value");
        env.Runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationRowSyncIndex(true);

        env.ReplyMatchingDescription(false, true);
        const auto subscription = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(subscription->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);
        env.CompleteAlter(dstAlterTxId);
        env.ReplyMatchingDescription(false, true);

        TAutoPtr<IEventHandle> handle;
        const auto [save, result] = env.Runtime.GrabEdgeEvents<TEvPrivate::TEvSchemaChangeDstAlterTxId,
            TEvPrivate::TEvSchemaChangeDstAlterResult>(handle);
        UNIT_ASSERT_C(!save, "second sync index build requested under tx " << save->TxId);
        UNIT_ASSERT_C(result->IsSuccess(), result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->DstAlterTxId, dstAlterTxId);
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", result->NotReplicatedIndexes),
            "by_other (ADD SYNC INDEX waits for another index build)");
        env.ExpectUnlink();
    }

    // A previous barrier's build name without a saved tx id must not defer a new sync index.
    Y_UNIT_TEST(StaleRecoveredBuildIndexWithoutTxIdDoesNotDeferNewSyncIndex) {
        auto schema = MakeSchemaChange(100, 10, 2, false);
        for (const TString name : {"by_value", "by_other"}) {
            auto* index = schema.MutableIndexes()->AddItems();
            index->SetName(name);
            index->SetType("GlobalSync");
            index->AddIndexColumns("value");
        }
        TSchemaAltererTestEnv env(schema, 0, false, false, true, false, {}, "by_value");
        env.Runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationRowSyncIndex(true);
        env.ReplyMatchingDescription(false, true);

        TAutoPtr<IEventHandle> handle;
        const auto [save, early] = env.Runtime.GrabEdgeEvents<TEvPrivate::TEvSchemaChangeDstAlterTxId,
            TEvPrivate::TEvSchemaChangeDstAlterResult>(handle);
        UNIT_ASSERT_C(!early, "barrier finished without the index, not replicated: "
            << JoinSeq(",", early->NotReplicatedIndexes));
        UNIT_ASSERT_VALUES_EQUAL(save->BuildIndex, "by_other");
        env.Runtime.Send(env.Alterer, env.Parent, new TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved(save->TxId));
        const auto transaction = env.GrabAlter();
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(transaction.GetOperationType()),
            static_cast<int>(NKikimrSchemeOp::ESchemeOpCreateIndexBuild));
        UNIT_ASSERT_VALUES_EQUAL(transaction.GetInitiateIndexBuild().GetIndex().GetName(), "by_other");
    }

    // A new barrier clears the previous barrier's persisted build index name.
    Y_UNIT_TEST(NewBarrierClearsPersistedBuildIndex) {
        TEnv env(MakeIndexReplicationFlags());
        const auto info = StartReplication(env);
        auto& runtime = env.GetRuntime();
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        DescribeReplication(env, info);

        NKikimrMiniKQL::TResult result;
        UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, info.ControllerId, Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Targets key '('('DstAlterBuildIndex (Utf8 '"by_stale"))))))
        ))", worker.ReplicationId(), worker.TargetId()), result), NKikimrProto::OK);

        const auto pipeService = MakePipePerNodeCacheID(false);
        const auto pipeCache = runtime.GetLocalServiceId(pipeService);
        const auto gate = runtime.Register(new TSchemaDescribeGate(
            pipeCache, env.GetSender(), env.GetPathId("/Root/replica1")));
        runtime.RegisterService(pipeService, gate);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, MakeSchemaChange()));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);

        UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, info.ControllerId, Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (SetResult 'Barrier (SelectRow 'Targets key '('DstAlterBuildIndex)))))
        ))", worker.ReplicationId(), worker.TargetId()), result), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result.GetValue().GetStruct(0).GetOptional().GetOptional()
            .GetStruct(0).GetOptional().GetText(), "");
        runtime.RegisterService(pipeService, pipeCache);
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TSchemaDescribeGate::Release));
    }

    Y_UNIT_TEST(RecoveryWaitsForDestinationShardCompletion) {
        constexpr ui64 dstAlterTxId = 100;
        TSchemaAltererTestEnv env(MakeSchemaChange(), dstAlterTxId);

        // This is a replacement actor with the persisted DDL TxId. The
        // published destination description already matches, but the shard's
        // completion remains delayed at SchemeShard.
        env.ReplyMatchingDescription();
        const auto subscription = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(subscription->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion*>(
            subscription->Get()->Ev.Get())->Record.GetTxId(), dstAlterTxId);

        env.Runtime.Send(env.Alterer, env.PipeCache,
            new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionRegistered(dstAlterTxId));
        // Only the completion notification permits another description and
        // the final release. A matching description alone produced no result.
        env.CompleteAlter(dstAlterTxId);
        env.ReplyMatchingDescription();

        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
        UNIT_ASSERT(result->Get()->IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->DstAlterTxId, dstAlterTxId);
        env.ExpectUnlink();
    }

    Y_UNIT_TEST(FreshAlterWaitsForCompletionAfterPipeRetry) {
        constexpr ui64 dstAlterTxId = 1;
        TSchemaAltererTestEnv env(MakeSchemaChange(), 0);

        env.ReplyMatchingDescription(false, false, true);
        const auto save = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterTxId>(env.Parent);
        UNIT_ASSERT_VALUES_EQUAL(save->Get()->TxId, dstAlterTxId);

        env.Runtime.Send(env.Alterer, env.Parent,
            new TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved(dstAlterTxId));
        const auto proposal = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(proposal->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType);

        // SchemeShard can publish the desired schema before the DDL completes.
        // Losing the proposal response must not release the worker on retry.
        env.Runtime.Send(env.Alterer, env.PipeCache,
            new TEvPipeCache::TEvDeliveryProblem(env.DstPathId.OwnerId, false));
        env.Runtime.Send(env.Alterer, env.Parent, NActors::NewEvent<TEvents::TEvWakeup>());
        env.Runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(env.Allocator);
        NTxProxy::TTxProxyServices services;
        services.LeaderPipeCache = env.PipeCache;
        env.Runtime.Send(env.Alterer, env.Allocator,
            new TEvTxUserProxy::TEvAllocateTxIdResult(dstAlterTxId + 1, services, {}));
        env.ReplyMatchingDescription();
        const auto subscription = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
        UNIT_ASSERT_VALUES_EQUAL(subscription->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion*>(
            subscription->Get()->Ev.Get())->Record.GetTxId(), dstAlterTxId);

        env.CompleteAlter(dstAlterTxId);
        env.ReplyMatchingDescription();
        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(env.Parent);
        UNIT_ASSERT(result->Get()->IsSuccess());
        env.ExpectUnlink();
    }

    Y_UNIT_TEST(PoisonUnlinksDestinationSchemaPipeCache) {
        TSchemaAltererTestEnv env(MakeSchemaChange(), 100);
        env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);

        env.Runtime.Send(env.Alterer, env.Parent, new TEvents::TEvPoison());
        env.ExpectUnlink();
    }

    Y_UNIT_TEST(CombinedFamilyCreationAndColumnReassignmentUsesOneAlter) {
        const auto schema = MakeFamilySchemaChange("ssd");
        TSchemaAltererTestEnv env(schema, 100);

        env.ReplyMatchingDescription();

        const auto transaction = env.GrabAlter();
        const auto& alter = transaction.GetAlterTable();
        UNIT_ASSERT_VALUES_EQUAL(alter.ColumnsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(alter.GetColumns(0).GetName(), "value");
        UNIT_ASSERT_VALUES_EQUAL(alter.GetColumns(0).GetFamilyName(), "archive");
        UNIT_ASSERT_VALUES_EQUAL(alter.GetPartitionConfig().ColumnFamiliesSize(), 2);

        env.Runtime.Send(env.Alterer, env.Parent, new TEvents::TEvPoison());
        env.ExpectUnlink();
    }

    Y_UNIT_TEST(ExtraUnusedDestinationFamilyDoesNotBlockAlter) {
        TSchemaAltererTestEnv env(MakeFamilySchemaChange("ssd"), 100);

        env.ReplyMatchingDescription(true);

        const auto transaction = env.GrabAlter();
        UNIT_ASSERT_VALUES_EQUAL(transaction.GetAlterTable().GetPartitionConfig().ColumnFamiliesSize(), 2);

        env.Runtime.Send(env.Alterer, env.Parent, new TEvents::TEvPoison());
        env.ExpectUnlink();
    }

    Y_UNIT_TEST_TWIN(CombinedFamilyCreationAndReassignmentCompletes, Zstd) {
        NTestHelpers::TFeatureFlags flags;
        flags.FeatureFlags.SetEnableRowTableZstdCompression(Zstd);
        TEnv env(flags);
        const auto info = StartReplication(env);
        const auto controllerId = info.ControllerId;
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());

        AttachWorkers(env, controllerId, {worker});

        auto schema = MakeFamilySchemaChange("test");
        schema.MutableFamilies(1)->SetCompression(Zstd ? TFamily::COMPRESSION_ZSTD : TFamily::COMPRESSION_LZ4);
        if constexpr (Zstd) {
            schema.MutableFamilies(1)->SetCompressionLevel(0);
        }

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema));
        const auto released = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(released->Get()->Record.GetSchema().SerializeAsString(), schema.SerializeAsString());

        const auto description = env.GetDescription("/Root/replica1");
        const auto& table = description.GetPathDescription().GetTable();
        ui32 archiveId = 0;
        for (const auto& family : table.GetPartitionConfig().GetColumnFamilies()) {
            if (family.GetName() == "archive") {
                archiveId = family.GetId();
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(family.GetColumnCodec()),
                    static_cast<ui32>(Zstd ? NKikimrSchemeOp::ColumnCodecZSTD : NKikimrSchemeOp::ColumnCodecLZ4));
                if constexpr (Zstd) {
                    UNIT_ASSERT(family.HasColumnCodecLevel());
                    UNIT_ASSERT_VALUES_EQUAL(family.GetColumnCodecLevel(), 0);
                }
            }
        }

        UNIT_ASSERT(archiveId);

        bool reassigned = false;
        for (const auto& column : table.GetColumns()) {
            if (column.GetName() == "value") {
                reassigned = column.GetFamily() == archiveId;
            }
        }

        UNIT_ASSERT(reassigned);

        CompleteSchemaChange(env, controllerId, worker, schema);

        if constexpr (Zstd) {
            auto levelOnly = schema;
            levelOnly.MutableVersion()->SetStep(150);
            levelOnly.MutableVersion()->SetTxId(15);
            levelOnly.SetSourceSchemaVersion(3);
            levelOnly.MutableFamilies(1)->SetCompressionLevel(9);
            env.SendAsync(controllerId, MakeSchemaChangeReport(worker, levelOnly));
            const auto release = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL(
                release->Get()->Record.GetSchema().SerializeAsString(), levelOnly.SerializeAsString());
            const auto updated = env.GetDescription("/Root/replica1");
            const auto& families = updated.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies();
            const auto* archive = FindIfPtr(families, [](const auto& family) {
                return family.GetName() == "archive";
            });
            UNIT_ASSERT(archive);
            UNIT_ASSERT_VALUES_EQUAL(archive->GetColumnCodecLevel(), 9);
            CompleteSchemaChange(env, controllerId, worker, levelOnly);
        }

        auto next = schema;
        next.MutableVersion()->SetStep(200);
        next.MutableVersion()->SetTxId(20);
        next.SetSourceSchemaVersion(4);
        next.MutableFamilies(1)->SetCompression(TFamily::COMPRESSION_OFF);
        next.MutableFamilies(1)->ClearCompressionLevel();

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, next));
        const auto nextRelease = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(nextRelease->Get()->Record.GetSchema().SerializeAsString(), next.SerializeAsString());

        const auto updated = env.GetDescription("/Root/replica1");
        const auto& updatedTable = updated.GetPathDescription().GetTable();
        for (const auto& item : updatedTable.GetPartitionConfig().GetColumnFamilies()) {
            if (item.GetName() == "archive") {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(item.GetColumnCodec()),
                    static_cast<ui32>(NKikimrSchemeOp::ColumnCodecPlain));
            }
        }

        CompleteSchemaChange(env, controllerId, worker, next);

        auto withoutMedia = next;
        withoutMedia.MutableVersion()->SetStep(300);
        withoutMedia.MutableVersion()->SetTxId(30);
        withoutMedia.SetSourceSchemaVersion(5);
        withoutMedia.MutableFamilies(1)->ClearMedia();

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, withoutMedia));
        const auto resetRelease = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(resetRelease->Get()->Record.GetSchema().SerializeAsString(), withoutMedia.SerializeAsString());

        const auto reset = env.GetDescription("/Root/replica1");
        bool mediaReset = false;
        for (const auto& family : reset.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies()) {
            if (family.GetId() == archiveId) {
                mediaReset = family.GetStorageConfig().GetData().GetAllowOtherKinds();
            }
        }

        UNIT_ASSERT(mediaReset);

        CompleteSchemaChange(env, controllerId, worker, withoutMedia);

        auto withColumn = withoutMedia;
        withColumn.MutableVersion()->SetStep(400);
        withColumn.MutableVersion()->SetTxId(40);
        withColumn.SetSourceSchemaVersion(6);
        auto* extra = withColumn.AddColumns();
        extra->SetName("extra");
        extra->SetType("Uint64");
        extra->SetFamily("archive");

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, withColumn));
        const auto columnRelease = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(columnRelease->Get()->Record.GetSchema().SerializeAsString(), withColumn.SerializeAsString());

        const auto withColumnDescription = env.GetDescription("/Root/replica1");
        bool added = false;
        for (const auto& column : withColumnDescription.GetPathDescription().GetTable().GetColumns()) {
            if (column.GetName() == "extra") {
                added = column.GetFamily() == archiveId;
            }
        }

        UNIT_ASSERT(added);
    }

    Y_UNIT_TEST(UnavailableFamilyPoolStopsReplication) {
        TEnv env;
        const auto info = StartReplication(env);
        const auto controllerId = info.ControllerId;
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());

        AttachWorkers(env, controllerId, {worker});

        const auto schema = MakeFamilySchemaChange("unavailable_pool_kind");

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema));
        bool failed = false;
        for (ui32 attempt = 0; attempt < 100; ++attempt) {
            const auto state = DescribeReplication(env, info);
            if (state->Get()->Record.GetState().HasError()) {
                const TString issue = state->Get()->Record.GetState().GetError().DebugString();
                UNIT_ASSERT_C(issue.find("unavailable_pool_kind") != TString::npos, issue);
                failed = true;
                break;
            }

            Sleep(TDuration::MilliSeconds(10));
        }

        UNIT_ASSERT(failed);

        const auto description = env.GetDescription("/Root/replica1");
        for (const auto& family : description.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies()) {
            UNIT_ASSERT_VALUES_UNEQUAL(family.GetName(), "archive");
        }
    }

    Y_UNIT_TEST(PauseCancelsStrandedCollectingBarrierAfterWorkerError) {
        TEnv env;
        const auto info = StartReplication(env);
        const auto controllerId = info.ControllerId;

        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto first = TWorkerId::Parse(run->Get()->Record.GetWorker());
        const auto second = RegisterSecondWorker(env, controllerId, first);

        env.SendAsync(controllerId, MakeSchemaChangeReport(first, MakeSchemaChange()));
        env.SendAsync(controllerId, new TEvService::TEvWorkerStatus(second,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "reader failed"));

        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());

        RequestPause(env, info, 1000);
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        SendWorkerStopped(env, controllerId, first);
        SendWorkerStopped(env, controllerId, second);
        WaitForPaused(env, info);

        RestartController(env, controllerId);
        env.SendAsync(controllerId, new TEvService::TEvStatus());
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasPaused());
    }

    Y_UNIT_TEST(PauseRecoversUnfinishedAppliedBarrierAfterWorkerError) {
        TEnv env;
        const auto info = StartReplication(env);
        const auto controllerId = info.ControllerId;

        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto first = TWorkerId::Parse(run->Get()->Record.GetWorker());
        const auto second = RegisterSecondWorker(env, controllerId, first);

        const auto schema = MakeSchemaChange();

        env.SendAsync(controllerId, MakeSchemaChangeReport(first, schema));
        env.SendAsync(controllerId, MakeSchemaChangeReport(second, schema));
        for (ui32 i = 0; i < 2; ++i) {
            env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        }

        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1")
            .GetPathDescription().GetTable().ColumnsSize(), 3);

        for (const auto& id : {first, second}) {
            env.SendAsync(controllerId, MakeSchemaChangeReport(id, schema, true));
            env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        }

        env.SendAsync(controllerId, MakeSchemaChangeReport(first, schema, false, true));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(controllerId, new TEvService::TEvWorkerStatus(second,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "reader failed"));

        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());

        RequestPause(env, info, 1001);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        // The durable Applied barrier is retained. Only its unfinished
        // worker is restarted, so its completion can release the deferred
        // lifecycle change even after the controller restarts.
        const auto stop = env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), second);

        SendWorkerStopped(env, controllerId, second);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        RestartController(env, controllerId);
        AttachWorkers(env, controllerId, {first, second});
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        const auto restored = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(restored->Get()->Record.GetApplied());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(restored->Get()->Record.GetWorker()), second);

        env.SendAsync(controllerId, MakeSchemaChangeReport(second, schema, false, true));
        const auto completed = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(completed->Get()->Record.GetCompleted());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(completed->Get()->Record.GetWorker()), second);

        for (ui32 i = 0; i < 2; ++i) {
            env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        }

        for (const auto& id : {first, second}) {
            SendWorkerStopped(env, controllerId, id);
        }

        WaitForPaused(env, info);
    }

    Y_UNIT_TEST(PauseRecoversHealthySiblingBarrierAfterErrorRestart) {
        TEnv env;
        const auto info = StartReplication(env, 2);
        const auto controllerId = info.ControllerId;

        const auto firstRun = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto secondRun = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto barrierWorker = TWorkerId::Parse(firstRun->Get()->Record.GetWorker());
        const auto failedWorker = TWorkerId::Parse(secondRun->Get()->Record.GetWorker());
        UNIT_ASSERT_VALUES_UNEQUAL(barrierWorker.TargetId(), failedWorker.TargetId());

        AttachWorkers(env, controllerId, {barrierWorker, failedWorker});

        const auto schema = MakeSchemaChange();

        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema));
        const auto release = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(release->Get()->Record.GetWorker()), barrierWorker);

        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema, true));
        const auto applied = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(applied->Get()->Record.GetApplied());

        env.SendAsync(controllerId, new TEvService::TEvWorkerStatus(failedWorker,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "reader failed"));

        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());

        // Restart while Error, before requesting pause. The new controller
        // has no worker commands and stops both workers reported by service,
        // including the healthy target's barrier worker.
        RestartController(env, controllerId);
        AttachWorkers(env, controllerId, {barrierWorker, failedWorker});
        THashSet<TWorkerId> stopped;
        for (ui32 i = 0; i < 2; ++i) {
            const auto stop = env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
            stopped.insert(TWorkerId::Parse(stop->Get()->Record.GetWorker()));
        }

        UNIT_ASSERT(stopped.contains(barrierWorker));
        UNIT_ASSERT(stopped.contains(failedWorker));
        for (const auto& id : {barrierWorker, failedWorker}) {
            SendWorkerStopped(env, controllerId, id);
        }

        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());

        RequestPause(env, info, 1002);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        // Progress must re-register the healthy sibling's durable worker;
        // the old target-error-only recovery would never emit this run.
        const auto replacement = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(replacement->Get()->Record.GetWorker()), barrierWorker);

        AttachWorkers(env, controllerId, {barrierWorker});
        const auto replay = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(replay->Get()->Record.GetApplied());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(replay->Get()->Record.GetWorker()), barrierWorker);

        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema, false, true));
        const auto completed = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(completed->Get()->Record.GetCompleted());

        const auto finalStop = env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(finalStop->Get()->Record.GetWorker()), barrierWorker);

        SendWorkerStopped(env, controllerId, barrierWorker);
        WaitForPaused(env, info);
    }

    Y_UNIT_TEST(PauseRecoversDetachedSiblingWithoutControllerRestart) {
        TEnv env;
        const auto info = StartReplication(env, 2);
        const auto controllerId = info.ControllerId;

        const auto firstRun = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto secondRun = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto barrierWorker = TWorkerId::Parse(firstRun->Get()->Record.GetWorker());
        const auto failedWorker = TWorkerId::Parse(secondRun->Get()->Record.GetWorker());
        UNIT_ASSERT_VALUES_UNEQUAL(barrierWorker.TargetId(), failedWorker.TargetId());

        AttachWorkers(env, controllerId, {barrierWorker, failedWorker});

        const auto schema = MakeSchemaChange();

        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema));
        const auto release = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(release->Get()->Record.GetWorker()), barrierWorker);

        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema, true));
        const auto applied = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(applied->Get()->Record.GetApplied());

        env.SendAsync(controllerId, new TEvService::TEvWorkerStatus(failedWorker,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "reader failed"));
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());

        // The healthy target's worker exhausts transient retries while the
        // replication is Error. It is detached from TSessionInfo without a
        // controller restart; its TWorkerInfo must not retain that session.
        env.SendAsync(controllerId, new TEvService::TEvWorkerStatus(barrierWorker,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_UNSPECIFIED, ""));
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());

        RequestPause(env, info, 1003);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        // A stale session ID would suppress recovery and never emit this run.
        const auto replacement = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(replacement->Get()->Record.GetWorker()), barrierWorker);

        AttachWorkers(env, controllerId, {barrierWorker});
        const auto replay = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(replay->Get()->Record.GetApplied());

        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema, false, true));
        const auto completed = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(completed->Get()->Record.GetCompleted());

        for (ui32 i = 0; i < 2; ++i) {
            env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        }

        for (const auto& id : {barrierWorker, failedWorker}) {
            SendWorkerStopped(env, controllerId, id);
        }

        WaitForPaused(env, info);
    }

    Y_UNIT_TEST(PauseKeepsWorkerRegistrationAliveAfterRestart) {
        TEnv env;
        const auto info = StartReplication(env);
        const auto controllerId = info.ControllerId;

        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        const TString topicPath = run->Get()->Record.GetCommand().GetRemoteTopicReader().GetTopicPath();

        AttachWorkers(env, controllerId, {worker});

        const auto schema = MakeSchemaChange();

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema, true));
        const auto applied = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(applied->Get()->Record.GetApplied());

        auto& runtime = env.GetRuntime();
        const auto schemeCache = runtime.GetLocalServiceId(MakeSchemeCacheID());
        const auto describeTopicGate = runtime.Register(
            new TDescribePathRequestGate(schemeCache, env.GetSender(), topicPath));
        runtime.RegisterService(MakeSchemeCacheID(), describeTopicGate);

        RestartController(env, controllerId);
        env.SendAsync(controllerId, new TEvService::TEvStatus());

        const auto blocked = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(blocked->Get()->Tag, TDescribePathRequestGate::RequestBlockedTag());

        RequestPause(env, info, 1004);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        runtime.RegisterService(MakeSchemeCacheID(), schemeCache);
        env.SendAsync(describeTopicGate,
            NActors::NewEvent<TEvents::TEvWakeup>(TDescribePathRequestGate::ReleaseRequestTag()));

        const auto replacement = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(replacement->Get()->Record.GetWorker()), worker);

        AttachWorkers(env, controllerId, {worker});
        const auto replay = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(replay->Get()->Record.GetApplied());

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema, false, true));
        const auto completed = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(completed->Get()->Record.GetCompleted());

        runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        SendWorkerStopped(env, controllerId, worker);
        WaitForPaused(env, info);
    }

    Y_UNIT_TEST(ConfigurationUpdatePreservesDeferredPauseAcrossRestart) {
        TEnv env;
        const auto info = StartReplication(env);
        const auto controllerId = info.ControllerId;
        const auto owner = [&] { return TPathId::FromProto(env.GetDescription("/Root/replica1")
            .GetPathDescription().GetTable().GetReplicationConfig().GetOwnerPathId()); };

        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());

        AttachWorkers(env, controllerId, {worker});
        UNIT_ASSERT_VALUES_EQUAL(owner(), info.PathId);

        const auto schema = MakeSchemaChange();

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema, true));
        const auto applied = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(applied->Get()->Record.GetApplied());

        RequestPause(env, info, 1005);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        RequestConfigUpdate(env, info, 1006);
        UNIT_ASSERT_VALUES_EQUAL(owner(), info.PathId);

        RestartController(env, controllerId);
        AttachWorkers(env, controllerId, {worker});
        UNIT_ASSERT_VALUES_EQUAL(owner(), info.PathId);
        const auto replay = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(replay->Get()->Record.GetApplied());

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema, false, true));
        const auto completed = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(completed->Get()->Record.GetCompleted());

        env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        SendWorkerStopped(env, controllerId, worker);
        WaitForPaused(env, info);
    }

    void CheckSourceDropIndex(NKikimrSchemeOp::EIndexType type, bool globalConsistency,
            bool schemaChanges = true, bool enableAfterCreation = false)
    {
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        flags.SetEnableAsyncIndexReplication(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(schemaChanges);
        TEnv env(flags);
        const auto info = StartReplication(env, 1, "root@builtin", globalConsistency, true, type, false);
        NYdb::NTable::TTableClient client(env.GetDriver(), NYdb::NTable::TClientSettings()
            .DiscoveryEndpoint(env.GetEndpoint())
            .Database(env.GetDatabase()));
        auto session = CreateTableSession(env, client);
        const auto upsert = [&](ui32 key) {
            constexpr ui32 MaxUpsertAttempts = 50;
            const auto retryDelay = TDuration::MilliSeconds(100);

            for (ui32 attempt = 0; attempt < MaxUpsertAttempts; ++attempt) {
                const auto result = session.ExecuteDataQuery(Sprintf(
                    "UPSERT INTO `/Root/table1` (key, value) VALUES (%u, 'value');", key),
                    NYdb::NTable::TTxControl::BeginTx()
                            .CommitTx()).GetValueSync();
                if (result.IsSuccess()) {
                    return;
                }

                const auto status = result.GetStatus();
                // Source stream setup and index changes can temporarily block writes.
                const bool retryable = status == NYdb::EStatus::ABORTED
                    || status == NYdb::EStatus::SCHEME_ERROR
                    || status == NYdb::EStatus::OVERLOADED;
                UNIT_ASSERT_C(retryable, status << ": " << result.GetIssues().ToString());
                UNIT_ASSERT_C(attempt + 1 < MaxUpsertAttempts,
                    "Upsert retry limit reached: " << status << ": " << result.GetIssues().ToString());

                Sleep(retryDelay);
            }
        };
        const auto waitForRow = [&](ui32 key) {
            for (ui32 attempt = 0; attempt < 600; ++attempt) {
                const auto result = session.ExecuteDataQuery(Sprintf(
                    "SELECT key FROM `/Root/replica1` WHERE key = %u;", key),
                    NYdb::NTable::TTxControl::BeginTx()
                        .CommitTx()).GetValueSync();
                if (result.IsSuccess() && result.GetResultSet(0).RowsCount() == 1) {
                    return;
                }

                const auto replication = DescribeReplication(env, info);
                UNIT_ASSERT_C(!replication->Get()->Record.GetState().HasError(),
                    replication->Get()->Record.DebugString());

                Sleep(TDuration::MilliSeconds(100));
            }

            UNIT_FAIL("Timed out waiting for replicated row");
        };
        upsert(1);
        waitForRow(1);
        if (enableAfterCreation) {
            env.GetRuntime().GetAppData().FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        }

        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), 1);

        const auto manualDrop = session.ExecuteSchemeQuery(
            "ALTER TABLE `/Root/replica1` DROP INDEX by_value;").GetValueSync();
        UNIT_ASSERT(!manualDrop.IsSuccess());

        const auto drop = session.ExecuteSchemeQuery(
            "ALTER TABLE `/Root/table1` DROP INDEX by_value;").GetValueSync();
        UNIT_ASSERT_C(drop.IsSuccess(), drop.GetIssues().ToString());
        if (!schemaChanges) {
            for (ui32 attempt = 0; attempt < 600; ++attempt) {
                if (DescribeReplication(env, info)->Get()->Record.GetState().HasError()) {
                    return;
                }

                Sleep(TDuration::MilliSeconds(100));
            }

            UNIT_FAIL("Missing index stream did not produce a terminal error");
        }

        for (ui32 attempt = 0; attempt < 600; ++attempt) {
            if (!env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize()) {
                upsert(2);
                waitForRow(2);
                UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());
                return;
            }

            const auto replication = DescribeReplication(env, info);
            UNIT_ASSERT_C(!replication->Get()->Record.GetState().HasError(), replication->Get()->Record.DebugString());

            Sleep(TDuration::MilliSeconds(100));
        }

        UNIT_FAIL("Timed out waiting for replicated DROP INDEX");
    }

    void CheckDroppedIndexDelayedCompleteWorkerSet(bool globalConsistency, bool restart) {
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        TEnv env(flags);
        auto& runtime = env.GetRuntime();
        runtime.SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        // Keep the real data-plane service and copy its handshakes for RestartController.
        const auto workerStarts = std::make_shared<std::atomic<ui32>>(0);
        const auto info = StartReplication(env, 1, "root@builtin", globalConsistency, true,
            NKikimrSchemeOp::EIndexTypeGlobal, false, Nothing(), workerStarts);
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        const auto readPersistedTargets = [&] {
            return ReadControllerQuery(runtime, info.ControllerId, R"((
                (let range '('('ReplicationId (Uint64 '1) (Uint64 '1)) '('Id (Null) (Void))))
                (return (AsList (SetResult 'Rows (SelectRange 'Targets range
                    '('Id 'SrcPath 'DstPath 'WorkerSetComplete) '())))))
            )");
        };
        const auto assertPersistedTargets = [&](ui32 expected) {
            const auto result = readPersistedTargets();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetValue().GetStruct(0).GetOptional().GetStruct(0).ListSize(),
                expected, result.DebugString());
        };
        const auto upsert = [&](ui32 key) {
            UNIT_ASSERT_C(WaitFor([&] {
                const auto result = session.ExecuteDataQuery(Sprintf(
                    "UPSERT INTO `/Root/table1` (key, value) VALUES (%u, 'value');", key),
                    NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
                if (result.IsSuccess()) {
                    return true;
                }
                const auto status = result.GetStatus();
                UNIT_ASSERT_C(status == NYdb::EStatus::ABORTED || status == NYdb::EStatus::SCHEME_ERROR
                    || status == NYdb::EStatus::OVERLOADED, result.GetIssues().ToString());
                return false;
            }, 600), "Source UPSERT did not succeed");
        };
        const auto waitForRow = [&](ui32 key) {
            UNIT_ASSERT_C(WaitFor([&] {
                const auto state = DescribeReplication(env, info);
                UNIT_ASSERT_C(!state->Get()->Record.GetState().HasError(), state->Get()->Record.DebugString());
                const auto rows = session.ExecuteDataQuery(Sprintf(
                    "SELECT key FROM `/Root/replica1` WHERE key = %u;", key),
                    NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
                return rows.IsSuccess() && rows.GetResultSet(0).RowsCount() == 1;
            }, 600), "Destination did not receive row " << key);
        };

        upsert(1);
        waitForRow(1);
        const auto initial = DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(initial->Get()->Record.TargetsSize(), 2);
        ui64 indexId = 0;
        for (const auto& target : initial->Get()->Record.GetTargets()) {
            if (target.GetDstPath() == "/Root/replica1/by_value/indexImplTable") {
                indexId = target.GetId();
            }
        }
        UNIT_ASSERT_C(indexId, initial->Get()->Record.DebugString());
        assertPersistedTargets(2);

        const auto controller = InstallControllerGate(env, info.ControllerId,
            [indexId](THolder<IActor> actor, TActorId notify) {
                return new TCompleteWorkerSetGate(std::move(actor), indexId, notify);
            });
        // Refreshing the source proxy starts another real registration pass.
        // Only the index completion is held; the base-table barrier remains usable.
        RequestConfigUpdate(env, info, 1001);
        const auto blocked = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(blocked->Get()->Tag, TCompleteWorkerSetGate::Blocked);
        UNIT_ASSERT_VALUES_EQUAL(blocked->Cookie, indexId);

        const auto dropped = session.ExecuteSchemeQuery(
            "ALTER TABLE `/Root/table1` DROP INDEX by_value;").GetValueSync();
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
        UNIT_ASSERT_C(WaitFor([&] {
            const auto state = DescribeReplication(env, info);
            UNIT_ASSERT_C(!state->Get()->Record.GetState().HasError(), state->Get()->Record.DebugString());
            if (state->Get()->Record.TargetsSize() != 1) {
                return false;
            }
            const auto dst = env.GetDescription("/Root/replica1");
            return dst.GetSchemeStatus() == NKikimrScheme::StatusSuccess
                && dst.GetPathDescription().HasTable()
                && dst.GetPathDescription().GetTable().TableIndexesSize() == 0;
        }, 600), "Index target or destination index was not removed: "
            << DescribeReplication(env, info)->Get()->Record.DebugString()
            << env.GetDescription("/Root/replica1").ShortDebugString());
        assertPersistedTargets(1);
        upsert(2);
        waitForRow(2);

        Cerr << "Delayed CompleteWorkerSet: index target " << indexId
            << " removed from memory and storage; releasing original registrar event" << Endl;
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TCompleteWorkerSetGate::Release));
        const auto released = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(released->Get()->Tag, TCompleteWorkerSetGate::Released);
        const auto afterRelease = DescribeReplication(env, info);
        UNIT_ASSERT_C(!afterRelease->Get()->Record.GetState().HasError(), afterRelease->Get()->Record.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(afterRelease->Get()->Record.TargetsSize(), 1);

        const auto persisted = readPersistedTargets();
        const auto persistedCount = persisted.GetValue().GetStruct(0).GetOptional().GetStruct(0).ListSize();
        Cerr << "Delayed CompleteWorkerSet: persisted targets=" << persistedCount
            << " in-memory targets=" << afterRelease->Get()->Record.TargetsSize()
            << " storage=" << persisted.DebugString() << Endl;

        if (restart) {
            UNIT_ASSERT(RestartController(env, info.ControllerId) > info.Generation);
            UNIT_ASSERT_C(WaitFor([&] {
                const auto state = DescribeReplication(env, info);
                return state->Get()->Record.GetState().HasError()
                    || (state->Get()->Record.TargetsSize() == 1 && state->Get()->Record.GetState().HasStandBy());
            }, 600), "Replication did not recover after controller restart");
            const auto recovered = DescribeReplication(env, info);
            UNIT_ASSERT_C(!recovered->Get()->Record.GetState().HasError(),
                "Delayed CompleteWorkerSet broke replication after restart: " << recovered->Get()->Record.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(recovered->Get()->Record.TargetsSize(), 1);
        }

        UNIT_ASSERT_VALUES_EQUAL_C(persistedCount, 1,
            "Delayed CompleteWorkerSet recreated the dropped index target: " << persisted.DebugString());
        assertPersistedTargets(1);
        upsert(3);
        waitForRow(3);
    }

    Y_UNIT_TEST_TWIN(DroppedIndexIgnoresDelayedCompleteWorkerSet, GlobalConsistency) {
        CheckDroppedIndexDelayedCompleteWorkerSet(GlobalConsistency, false);
    }

    Y_UNIT_TEST_TWIN(DroppedIndexIgnoresDelayedCompleteWorkerSetAfterRestart, GlobalConsistency) {
        CheckDroppedIndexDelayedCompleteWorkerSet(GlobalConsistency, true);
    }

    class TLateIndexDropEnv {
    public:
        TLateIndexDropEnv()
            : Env(MakeIndexReplicationFlags())
            , Info(StartReplication(Env, 1, "root@builtin", true, true, NKikimrSchemeOp::EIndexTypeGlobal, false))
            , Client(CreateTableClient(Env))
            , Session(CreateTableSession(Env, Client))
        {
            Execute("UPSERT INTO `/Root/table1` (key, value) VALUES (1, 'before');");
            UNIT_ASSERT_C(WaitFor([&] {
                const auto dst = Env.GetDescription("/Root/replica1");
                return dst.GetSchemeStatus() == NKikimrScheme::StatusSuccess
                    && dst.GetPathDescription().GetSelf().GetCreateFinished();
            }, 600), "Destination table was not created: " << DescribeReplication(Env, Info)->Get()->Record.DebugString());
            WaitForRow("SELECT key FROM `/Root/replica1` WHERE key = 1;", "Destination did not receive the initial row");
            const auto description = DescribeReplication(Env, Info);
            for (const auto& target : description->Get()->Record.GetTargets()) {
                if (target.GetDstPath() == "/Root/replica1/by_value/indexImplTable") {
                    IndexId = target.GetId();
                }
            }
            UNIT_ASSERT(IndexId);
        }

        void DropIndexAndHoldDropDstResult() {
            Controller = InstallControllerGate(Env, Info.ControllerId,
                [indexId = IndexId](THolder<IActor> actor, TActorId notify) {
                    return new TDropDstResultGate(std::move(actor), indexId, notify);
                });
            const auto dropped = Session.ExecuteSchemeQuery(
                "ALTER TABLE `/Root/table1` DROP INDEX by_value;").GetValueSync();
            UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
            const auto blocked = Env.GetRuntime().GrabEdgeEvent<TEvents::TEvWakeup>(Env.GetSender(), TDuration::Seconds(60));
            UNIT_ASSERT_C(blocked, "DropDstResult of the dropped index target was not observed");
            UNIT_ASSERT_VALUES_EQUAL(blocked->Get()->Tag, TDropDstResultGate::Blocked);
            UNIT_ASSERT_VALUES_EQUAL(blocked->Cookie, IndexId);
        }

        void ReleaseDropDstResult() {
            Env.SendAsync(Controller, NActors::NewEvent<TEvents::TEvWakeup>(TDropDstResultGate::Release));
            const auto released = Env.GetRuntime().GrabEdgeEvent<TEvents::TEvWakeup>(Env.GetSender(), TDuration::Seconds(60));
            UNIT_ASSERT_C(released, "The held DropDstResult was not released");
            UNIT_ASSERT_VALUES_EQUAL(released->Get()->Tag, TDropDstResultGate::Released);
        }

        NYdb::NTable::TDataQueryResult Execute(const TString& query) {
            std::optional<NYdb::NTable::TDataQueryResult> result;
            const auto status = Client.RetryOperationSync([&](NYdb::NTable::TSession retrySession) {
                result.emplace(retrySession.ExecuteDataQuery(query,
                    NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync());
                return NYdb::TStatus(*result);
            });
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
            return std::move(*result);
        }

        void WaitForRow(const TString& query, const TString& message) {
            UNIT_ASSERT_C(WaitFor([&] {
                return Execute(query).GetResultSet(0).RowsCount() == 1;
            }, 600), message << ": " << DescribeReplication(Env, Info)->Get()->Record.DebugString());
        }

        void AssertHealthy(ui32 targets) {
            const auto replication = DescribeReplication(Env, Info);
            UNIT_ASSERT_C(!replication->Get()->Record.GetState().HasError(), replication->Get()->Record.DebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(replication->Get()->Record.TargetsSize(), targets,
                replication->Get()->Record.DebugString());
        }

        TTestEnv Env;
        TReplicationTestInfo Info;
        NYdb::NTable::TTableClient Client;
        NYdb::NTable::TSession Session;
        ui64 IndexId = 0;
        TActorId Controller;
    };

    Y_UNIT_TEST(ShouldReplicateRecreatedIndexWhenOldIndexDropCompletesLate) {
        // given
        TLateIndexDropEnv env;
        env.DropIndexAndHoldDropDstResult();
        AddSyncIndex(env.Session, "/Root/table1", "by_value");
        UNIT_ASSERT_C(WaitFor([&] {
            const auto description = env.Env.GetDescription("/Root/replica1");
            const auto& table = description.GetPathDescription().GetTable();
            return table.TableIndexesSize() == 1
                && table.GetTableIndexes(0).GetState() == NKikimrSchemeOp::EIndexStateReady;
        }, 1200), "Recreated index did not become ready on the destination");
        env.ReleaseDropDstResult();

        // when
        env.Execute("UPSERT INTO `/Root/table1` (key, value) VALUES (3, 'witness');");

        // then
        env.WaitForRow("SELECT key FROM `/Root/replica1` VIEW by_value WHERE value = 'witness';",
            "A row written after the late drop result is not readable through the recreated index");
        env.AssertHealthy(2);
    }

    Y_UNIT_TEST(ShouldRemoveDroppedIndexTargetWhenReplicationResumesBeforeItsDropCompletes) {
        // given
        TLateIndexDropEnv env;
        env.DropIndexAndHoldDropDstResult();
        RequestPause(env.Env, env.Info, 1001);
        UNIT_ASSERT_C(WaitFor([&] {
            return DescribeReplication(env.Env, env.Info)->Get()->Record.GetState().HasPaused();
        }, 600), "Replication did not pause");
        RequestStandBy(env.Env, env.Info, 1002);
        env.ReleaseDropDstResult();

        // when
        env.Execute("UPSERT INTO `/Root/table1` (key, value) VALUES (2, 'after');");

        // then
        env.WaitForRow("SELECT key FROM `/Root/replica1` WHERE key = 2;",
            "GLOBAL commits stalled after the replication resumed with a dropped index target");
        env.AssertHealthy(1);
    }

    void CheckRecreatedSyncIndexWithDelayedDropDstResult(bool restart) {
        TEnv env(MakeIndexReplicationFlags());
        auto& runtime = env.GetRuntime();
        const auto workerStarts = std::make_shared<std::atomic<ui32>>(0);
        const auto info = StartReplication(env, 1, "root@builtin", true, true,
            NKikimrSchemeOp::EIndexTypeGlobal, false, Nothing(), workerStarts);
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        const auto execute = [&](const TString& query) {
            return session.ExecuteDataQuery(query,
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        };
        const auto write = [&](const TString& query) {
            UNIT_ASSERT_C(WaitFor([&] {
                return execute(query).IsSuccess();
            }, 600), "Source write failed: " << query);
        };
        const auto waitForRow = [&](ui32 key) {
            UNIT_ASSERT_C(WaitFor([&] {
                const auto state = DescribeReplication(env, info);
                UNIT_ASSERT_C(!state->Get()->Record.GetState().HasError(), state->Get()->Record.DebugString());
                const auto rows = execute(Sprintf("SELECT key FROM `/Root/replica1` WHERE key=%u;", key));
                return rows.IsSuccess() && rows.GetResultSet(0).RowsCount() == 1;
            }, 600), "Base table did not receive row " << key);
        };

        write("UPSERT INTO `/Root/table1` (key,value) VALUES (1,'before');");
        waitForRow(1);
        const auto addColumn = session.ExecuteSchemeQuery(
            "ALTER TABLE `/Root/table1` ADD COLUMN other Utf8;").GetValueSync();
        UNIT_ASSERT_C(addColumn.IsSuccess(), addColumn.GetIssues().ToString());
        UNIT_ASSERT_C(WaitFor([&] {
            return env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize() == 3;
        }, 600), "Setup ADD COLUMN did not reach the replica");
        write("UPSERT INTO `/Root/table1` (key,value,other) VALUES (2,'before','old');");
        waitForRow(2);

        const auto initial = DescribeReplication(env, info);
        ui64 oldIndexId = 0;
        for (const auto& target : initial->Get()->Record.GetTargets()) {
            if (target.GetDstPath() == "/Root/replica1/by_value/indexImplTable") {
                oldIndexId = target.GetId();
            }
        }
        UNIT_ASSERT_C(oldIndexId, initial->Get()->Record.DebugString());
        const auto controller = InstallControllerGate(env, info.ControllerId,
            [oldIndexId](THolder<IActor> actor, TActorId notify) {
                return new TDropDstResultGate(std::move(actor), oldIndexId, notify);
            });
        const auto dropped = session.ExecuteSchemeQuery(
            "ALTER TABLE `/Root/table1` DROP INDEX by_value;").GetValueSync();
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
        const auto blocked = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(blocked->Get()->Tag, TDropDstResultGate::Blocked);
        UNIT_ASSERT_VALUES_EQUAL(blocked->Cookie, oldIndexId);
        UNIT_ASSERT_C(WaitFor([&] {
            return env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize() == 0;
        }, 600), "Destination index was not dropped");

        const auto recreated = session.ExecuteSchemeQuery(
            "ALTER TABLE `/Root/table1` ADD INDEX by_value GLOBAL SYNC ON (other);").GetValueSync();
        UNIT_ASSERT_C(recreated.IsSuccess(), recreated.GetIssues().ToString());
        UNIT_ASSERT_C(WaitFor([&] {
            const auto state = DescribeReplication(env, info);
            UNIT_ASSERT_C(!state->Get()->Record.GetState().HasError(), state->Get()->Record.DebugString());
            return env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize() == 1;
        }, 600), "Destination index was not recreated while old DropDstResult was held");

        // Replication of this row proves that the new schema was processed
        // while the obsolete target still existed in the controller.
        write("UPSERT INTO `/Root/table1` (key,value,other) VALUES (3,'held','while-held');");
        waitForRow(3);
        Cerr << "Recreated index while old DropDstResult is held: "
            << DescribeReplication(env, info)->Get()->Record.DebugString() << Endl;

        if (restart) {
            // Recovery must load both generations and finish removing only
            // the old target, whose original completion is still held.
            UNIT_ASSERT_GT(RestartController(env, info.ControllerId), info.Generation);
            InvalidateTabletResolverCache(runtime, info.ControllerId);
        } else {
            env.SendAsync(controller, new TEvents::TEvWakeup(TDropDstResultGate::Release));
            const auto released = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL(released->Get()->Tag, TDropDstResultGate::Released);
        }
        UNIT_ASSERT_C(WaitFor([&] {
            const auto state = DescribeReplication(env, info);
            for (const auto& target : state->Get()->Record.GetTargets()) {
                if (target.GetId() == oldIndexId) {
                    return false;
                }
            }
            return true;
        }, 100), "Old index target was not removed");

        write("UPSERT INTO `/Root/table1` (key,value,other) VALUES (4,'after','witness');");
        waitForRow(4);
        const auto state = DescribeReplication(env, info);
        Cerr << "Recreated index after old target removal, base row 4 is visible: "
            << state->Get()->Record.DebugString()
            << " destination=" << env.GetDescription("/Root/replica1").GetPathDescription().GetTable().DebugString()
            << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(state->Get()->Record.TargetsSize(), 2,
            "Recreated sync index has no replication target after old target removal: "
                << state->Get()->Record.DebugString());
        ui64 newIndexId = 0;
        for (const auto& target : state->Get()->Record.GetTargets()) {
            if (target.GetDstPath() == "/Root/replica1/by_value/indexImplTable") {
                newIndexId = target.GetId();
            }
        }
        UNIT_ASSERT(newIndexId && newIndexId != oldIndexId);
        // Check backfill and writes made before and after old target removal,
        // including recovery when the controller was restarted.
        UNIT_ASSERT_C(WaitFor([&] {
            const auto rows = execute(
                "SELECT key FROM `/Root/replica1` VIEW by_value "
                "WHERE other IN ('old','while-held','witness') ORDER BY key;");
            if (!rows.IsSuccess() || rows.GetResultSet(0).RowsCount() != 3) {
                return false;
            }
            NYdb::TResultSetParser parser(rows.GetResultSet(0));
            for (const ui32 key : {2u, 3u, 4u}) {
                if (!parser.TryNextRow() || parser.ColumnParser("key").GetOptionalUint32() != key) {
                    return false;
                }
            }
            return true;
        }, 600), "Recreated index did not return keys 2, 3 and 4 from backfill and writes around old target removal");
        UNIT_ASSERT_VALUES_EQUAL(
            env.GetDescription("/Root/replica1").GetPathDescription().GetTable().GetTableIndexes(0).GetState(),
            NKikimrSchemeOp::EIndexStateReady);
    }

    Y_UNIT_TEST(RecreatedSyncIndexSurvivesDelayedOldDropDstResult) {
        CheckRecreatedSyncIndexWithDelayedDropDstResult(false);
    }

    Y_UNIT_TEST(RecreatedSyncIndexSurvivesDelayedOldDropDstResultAfterRestart) {
        CheckRecreatedSyncIndexWithDelayedDropDstResult(true);
    }

    Y_UNIT_TEST(SourceDropSyncIndexWithGlobalConsistency) {
        CheckSourceDropIndex(NKikimrSchemeOp::EIndexTypeGlobal, true);
    }

    Y_UNIT_TEST(SourceDropAsyncIndexWithRowConsistency) {
        CheckSourceDropIndex(NKikimrSchemeOp::EIndexTypeGlobalAsync, false);
    }

    Y_UNIT_TEST(SourceDropIndexWithoutSchemaChangesReportsError) {
        CheckSourceDropIndex(NKikimrSchemeOp::EIndexTypeGlobal, true, false);
    }

    Y_UNIT_TEST(SourceDropIndexWithSchemaChangesEnabledAfterCreationReportsError) {
        CheckSourceDropIndex(NKikimrSchemeOp::EIndexTypeGlobal, true, false, true);
    }

    Y_UNIT_TEST_TWIN(ShouldStopIndexedTableWorkersWhenOneOfItsTargetsFailsWithRowConsistency, IndexFails) {
        // given
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags);
        const auto info = StartReplication(env, 1, "root@builtin", false, true);
        std::optional<TWorkerId> base;
        std::optional<TWorkerId> index;
        for (ui32 i = 0; i < 2; ++i) {
            const auto run = GrabEdgeEventWithin<TEvService::TEvRunWorker>(env, TDuration::Seconds(30));
            UNIT_ASSERT_C(run, "Only " << i << " of 2 workers of the table were started");
            const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
            if (TString(run->Get()->Record.GetCommand().GetRemoteTopicReader().GetTopicPath()).Contains("/by_value/")) {
                index = worker;
            } else {
                base = worker;
            }
        }
        UNIT_ASSERT(base && index);
        const auto failed = IndexFails ? *index : *base;
        const auto other = IndexFails ? *base : *index;
        const auto failedSibling = RegisterSecondWorker(env, info.ControllerId, failed);

        // when
        env.SendAsync(info.ControllerId, new TEvService::TEvWorkerStatus(failed,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "topic not found"));

        // then
        THashSet<TWorkerId> stopped;
        for (ui32 i = 0; i < 2; ++i) {
            const auto stop = GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(30));
            UNIT_ASSERT_C(stop, "Only " << stopped.size() << " workers of the table were stopped");
            stopped.insert(TWorkerId::Parse(stop->Get()->Record.GetWorker()));
        }
        UNIT_ASSERT(stopped.contains(other));
        UNIT_ASSERT(stopped.contains(failedSibling));
        const auto extra = GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(5));
        UNIT_ASSERT_C(!extra, "Unexpected stop of worker " << TWorkerId::Parse(extra->Get()->Record.GetWorker()));
    }

    Y_UNIT_TEST(ShouldStopOnlyFailedDestinationWhenIndexedSourceHasTwoDestinationsWithRowConsistency) {
        // given
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags);
        const auto info = StartReplication(env, 1, "root@builtin", false, true, NKikimrSchemeOp::EIndexTypeGlobal,
            true, Nothing(), {}, Nothing(), TDuration::Seconds(10), true);
        THashMap<ui64, TWorkerId> runs;
        for (ui32 i = 0; i < 4; ++i) {
            const auto run = GrabEdgeEventWithin<TEvService::TEvRunWorker>(env, TDuration::Seconds(30));
            UNIT_ASSERT_C(run, "Only " << i << " of 4 workers of the destinations were started");
            const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
            runs.emplace(worker.TargetId(), worker);
        }
        const auto description = DescribeReplication(env, info);
        THashMap<TString, TWorkerId> workers;
        for (const auto& target : description->Get()->Record.GetTargets()) {
            const auto run = runs.find(target.GetId());
            UNIT_ASSERT_C(run != runs.end(), "No worker was started for " << target.GetDstPath());
            workers.emplace(target.GetDstPath(), run->second);
        }
        UNIT_ASSERT_VALUES_EQUAL(workers.size(), 4);

        // when
        env.SendAsync(info.ControllerId, new TEvService::TEvWorkerStatus(
            workers.at("/Root/replica1/by_value/indexImplTable"),
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "topic not found"));

        // then
        const auto stop = GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(30));
        UNIT_ASSERT_C(stop, "The base table worker of the failed destination was not stopped");
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), workers.at("/Root/replica1"));
        const auto extra = GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(5));
        UNIT_ASSERT_C(!extra, "Unexpected stop of worker " << TWorkerId::Parse(extra->Get()->Record.GetWorker()));
    }

    Y_UNIT_TEST(ShouldNotStopIndexedTableWorkersAgainWhenFailedTargetFailsAgainWithRowConsistency) {
        // given
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags);
        const auto info = StartReplication(env, 1, "root@builtin", false, true);
        std::optional<TWorkerId> index;
        for (ui32 i = 0; i < 2; ++i) {
            const auto run = GrabEdgeEventWithin<TEvService::TEvRunWorker>(env, TDuration::Seconds(30));
            UNIT_ASSERT_C(run, "Only " << i << " of 2 workers of the table were started");
            if (TString(run->Get()->Record.GetCommand().GetRemoteTopicReader().GetTopicPath()).Contains("/by_value/")) {
                index = TWorkerId::Parse(run->Get()->Record.GetWorker());
            }
        }
        UNIT_ASSERT(index);
        const auto sibling = RegisterSecondWorker(env, info.ControllerId, *index);
        env.SendAsync(info.ControllerId, new TEvService::TEvWorkerStatus(*index,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "topic not found"));
        for (ui32 i = 0; i < 2; ++i) {
            UNIT_ASSERT_C(GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(30)),
                "Only " << i << " of 2 workers of the table were stopped after the first error");
        }

        // when
        env.SendAsync(info.ControllerId, new TEvService::TEvWorkerStatus(sibling,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "topic not found"));

        // then
        const auto stop = GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(5));
        UNIT_ASSERT_C(!stop, "Worker " << TWorkerId::Parse(stop->Get()->Record.GetWorker()) << " was stopped again");
    }

    Y_UNIT_TEST(ShouldStopIndexedTableWorkersWhenSchemaChangeFailsWithRowConsistency) {
        // given
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags);
        const auto info = StartReplication(env, 1, "root@builtin", false, true);
        const auto [base, index] = GrabStartedBaseAndIndexWorkers(env);
        AttachWorkers(env, info.ControllerId, {base, index});

        // when
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(base, MakeFamilySchemaChange("unavailable_pool_kind")));

        // then
        THashSet<TWorkerId> stopped;
        while (!stopped.contains(index)) {
            const auto stop = GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(30));
            UNIT_ASSERT_C(stop, "The index worker was not stopped after the schema change error");
            stopped.insert(TWorkerId::Parse(stop->Get()->Record.GetWorker()));
        }
    }

    Y_UNIT_TEST(ShouldStopIndexedTableWorkersWhenSchemaChangeReportsConflictWithRowConsistency) {
        // given
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags);
        const auto info = StartReplication(env, 1, "root@builtin", false, true);
        const auto [base, index] = GrabStartedBaseAndIndexWorkers(env);
        const auto sibling = RegisterSecondWorker(env, info.ControllerId, base);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(base, MakeSchemaChange()));

        // when
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(sibling, MakeSchemaChange(50, 5, 1)));

        // then
        THashSet<TWorkerId> stopped;
        while (!stopped.contains(index)) {
            const auto stop = GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(30));
            UNIT_ASSERT_C(stop, "The index worker was not stopped after the conflicting schema reports");
            stopped.insert(TWorkerId::Parse(stop->Get()->Record.GetWorker()));
        }
    }

    Y_UNIT_TEST(ShouldNotStopIndexedTableWorkersAgainWhenBaseTableFailsAfterSchemaChangeErrorWithRowConsistency) {
        // given
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags);
        const auto info = StartReplication(env, 1, "root@builtin", false, true);
        const auto [base, index] = GrabStartedBaseAndIndexWorkers(env);
        AttachWorkers(env, info.ControllerId, {base, index});
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(base, MakeFamilySchemaChange("unavailable_pool_kind")));
        THashSet<TWorkerId> stopped;
        for (ui32 i = 0; i < 2; ++i) {
            const auto stop = GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(30));
            UNIT_ASSERT_C(stop, "Only " << stopped.size() << " workers of the table were stopped after the schema change error");
            stopped.insert(TWorkerId::Parse(stop->Get()->Record.GetWorker()));
        }
        UNIT_ASSERT(stopped.contains(base));
        UNIT_ASSERT(stopped.contains(index));

        // when
        env.SendAsync(info.ControllerId, new TEvService::TEvWorkerStatus(base,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "topic not found"));

        // then
        const auto stop = GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(5));
        UNIT_ASSERT_C(!stop, "Worker " << TWorkerId::Parse(stop->Get()->Record.GetWorker()) << " was stopped again");
    }

    Y_UNIT_TEST(IndexRetryPolicySurvivesControllerRestartAndFlagChange) {
        for (const bool schemaChanges : {false, true}) {
            TFeatureFlags flags;
            flags.SetEnableChangefeedsOnIndexTables(true);
            flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(schemaChanges);
            TEnv env(flags);
            const auto info = StartReplication(env, 1, "root@builtin", true, true);
            const auto checkWorkers = [&] {
                bool foundIndex = false;
                for (ui32 i = 0; i < 2; ++i) {
                    const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
                    const auto& reader = run->Get()->Record.GetCommand().GetRemoteTopicReader();
                    const bool isIndex = TString(reader.GetTopicPath()).Contains("/by_value/");
                    foundIndex |= isIndex;
                    UNIT_ASSERT_VALUES_EQUAL(reader.GetRetryOnSchemeError(), isIndex && schemaChanges);
                }

                UNIT_ASSERT(foundIndex);
            };
            checkWorkers();
            env.GetRuntime().GetAppData().FeatureFlags.SetEnableAsyncReplicationSchemaChanges(!schemaChanges);

            RestartController(env, info.ControllerId);
            env.SendAsync(info.ControllerId, new TEvService::TEvStatus());
            checkWorkers();
        }
    }

    Y_UNIT_TEST(DiscoversLegacyStreamCapabilityBeforeBootingIndexWorkers) {
        for (const bool schemaChanges : {false, true}) {
            TFeatureFlags flags;
            flags.SetEnableChangefeedsOnIndexTables(true);
            flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(schemaChanges);
            TEnv env(flags);
            const auto info = StartReplication(env, 1, "root@builtin", true, true);
            const auto checkWorkers = [&] {
                std::optional<TWorkerId> base;
                bool foundIndex = false;
                for (ui32 i = 0; i < 2; ++i) {
                    const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
                    const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
                    const auto& reader = run->Get()->Record.GetCommand().GetRemoteTopicReader();
                    const bool isIndex = TString(reader.GetTopicPath()).Contains("/by_value/");
                    foundIndex |= isIndex;
                    if (!isIndex) {
                        base = worker;
                    }

                    UNIT_ASSERT_VALUES_EQUAL(reader.GetRetryOnSchemeError(), isIndex && schemaChanges);
                    if (isIndex && base) {
                        // Discovery must be durable before an index starts.
                        UNIT_ASSERT(ReadStreamSchemaChanges(env, info.ControllerId, *base) == schemaChanges);
                    }
                }

                UNIT_ASSERT(base && foundIndex);
                return *base;
            };
            const auto base = checkWorkers();
            UNIT_ASSERT(ReadStreamSchemaChanges(env, info.ControllerId, base) == schemaChanges);

            ClearStreamSchemaChanges(env, info.ControllerId, base);
            // The current flag deliberately disagrees with the actual stream.
            env.GetRuntime().GetAppData().FeatureFlags.SetEnableAsyncReplicationSchemaChanges(!schemaChanges);

            RestartController(env, info.ControllerId);
            env.SendAsync(info.ControllerId, new TEvService::TEvStatus());
            UNIT_ASSERT_VALUES_EQUAL(checkWorkers(), base);
            UNIT_ASSERT(ReadStreamSchemaChanges(env, info.ControllerId, base) == schemaChanges);

            // The discovered value survives another restart as a known value.
            RestartController(env, info.ControllerId);
            env.SendAsync(info.ControllerId, new TEvService::TEvStatus());
            UNIT_ASSERT_VALUES_EQUAL(checkWorkers(), base);
            UNIT_ASSERT(ReadStreamSchemaChanges(env, info.ControllerId, base) == schemaChanges);
        }
    }

    Y_UNIT_TEST(LegacyStreamCapabilityDiscoveryFailureReportsError) {
        TEnv env(MakeIndexReplicationFlags());
        const auto info = StartReplication(env, 1, "root@builtin", true, true);
        std::optional<TWorkerId> base;
        for (ui32 i = 0; i < 2; ++i) {
            const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
            if (!TString(run->Get()->Record.GetCommand().GetRemoteTopicReader().GetTopicPath()).Contains("/by_value/")) {
                base = TWorkerId::Parse(run->Get()->Record.GetWorker());
            }
        }

        UNIT_ASSERT(base);

        ClearStreamSchemaChanges(env, info.ControllerId, *base);
        NYdb::NTable::TTableClient client(env.GetDriver(), NYdb::NTable::TClientSettings()
            .DiscoveryEndpoint(env.GetEndpoint())
            .Database(env.GetDatabase()));
        auto session = client.CreateSession().GetValueSync().GetSession();
        const auto table = env.GetDescription("/Root/table1").GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.CdcStreamsSize(), 1);
        const auto drop = session.ExecuteSchemeQuery(TStringBuilder() << "ALTER TABLE `/Root/table1` DROP CHANGEFEED `"
            << table.GetCdcStreams(0).GetName() << "`;").GetValueSync();
        UNIT_ASSERT_C(drop.IsSuccess(), drop.GetIssues().ToString());

        RestartController(env, info.ControllerId);
        for (ui32 attempt = 0; attempt < 50; ++attempt) {
            if (DescribeReplication(env, info)->Get()->Record.GetState().HasError()) {
                return;
            }

            Sleep(TDuration::MilliSeconds(100));
        }

        UNIT_FAIL("Failed capability discovery did not report an error");
    }

    Y_UNIT_TEST(DropIndexDuringGlobalCommitRetriesOnlyRemainingTargets) {
        TEnv env(MakeIndexReplicationFlags());
        const auto info = StartReplication(env, 1, "root@builtin", true, true);
        auto& runtime = env.GetRuntime();
        const auto [base, index] = AttachBaseAndIndexWorkers(env, info);
        DescribeReplication(env, info);

        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        const auto recorder = runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender()));
        runtime.RegisterService(MakeTxProxyID(), recorder);
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto assigned = env.Send<TEvService::TEvTxIdResult>(info.ControllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}));
        const auto writeTxId = assigned->Get()->Record.GetVersionTxIds(0).GetTxId();

        SendHeartbeat(env, info.ControllerId, base, TRowVersion(10000, 0));
        SendHeartbeat(env, info.ControllerId, index, TRowVersion(10000, 0));
        const auto commit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(commit->Get()->Record.GetTransaction().GetCommitWrites().TablesSize(), 2);

        auto schema = MakeSchemaChange(11000, 10, 2, false);
        schema.MutableIndexes();

        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(base, schema));
        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), index);

        // Leave the index worker registered: exclusion must not depend on its
        // stop acknowledgement, and DDL must not wait for this active commit.
        const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(release->Get()->Record.GetWorker()), base);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), 0);

        auto failure = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>();
        failure->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecError);

        runtime.Send(new IEventHandle(commit->Sender, env.GetSender(), failure.Release(), 0, writeTxId));
        const auto retry = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        const auto& retried = retry->Get()->Record.GetTransaction().GetCommitWrites();
        UNIT_ASSERT_VALUES_EQUAL(retried.GetWriteTxId(), writeTxId);
        UNIT_ASSERT_VALUES_EQUAL(retried.TablesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(retried.GetTables(0).GetTablePath(), "/Root/replica1");

        auto success = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>();
        success->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);

        runtime.Send(new IEventHandle(retry->Sender, env.GetSender(), success.Release(), 0, writeTxId));
        CompleteSchemaChange(env, info.ControllerId, base, schema);
        SendHeartbeat(env, info.ControllerId, base, TRowVersion(20000, 0));
        // A late heartbeat from the stopped index must not rejoin the quorum.
        SendHeartbeat(env, info.ControllerId, index, TRowVersion(1, 0));
        DescribeReplication(env, info);
        const auto next = env.Send<TEvService::TEvTxIdResult>(info.ControllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(15000, 0)}));
        SendHeartbeat(env, info.ControllerId, base, TRowVersion(30000, 0));
        const auto nextCommit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(nextCommit->Get()->Record.GetTransaction().GetCommitWrites().GetWriteTxId(),
            next->Get()->Record.GetVersionTxIds(0).GetTxId());
        UNIT_ASSERT_VALUES_EQUAL(nextCommit->Get()->Record.GetTransaction().GetCommitWrites().TablesSize(), 1);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        runtime.RegisterService(MakeTxProxyID(), txProxy);
    }

    void CheckLegacyIndexMetadataBarrier(bool emptyIndexes, bool legacyFirst) {
        TEnv env(MakeIndexReplicationFlags());
        const auto info = StartReplication(env, 1, "root@builtin", true, true);
        auto& runtime = env.GetRuntime();
        const auto [base, index] = AttachBaseAndIndexWorkers(env, info);
        const auto other = RegisterSecondWorker(env, info.ControllerId, base);
        auto schema = MakeSchemaChange(100, 10, 2, !emptyIndexes);
        schema.MutableIndexes();
        if (!emptyIndexes) {
            auto* retained = schema.MutableIndexes()->AddItems();
            retained->SetName("by_value");
            retained->SetType("GlobalSync");
            retained->AddIndexColumns("value");
        }

        auto legacy = schema;
        legacy.ClearIndexes();

        // Persist the same bytes that the previous parser produced, then
        // recover a collecting barrier before the upgraded worker reports.
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(base, legacyFirst ? legacy : schema));
        if (emptyIndexes && !legacyFirst) {
            runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        }

        DescribeReplication(env, info);
        RestartController(env, info.ControllerId);
        if (legacyFirst || !emptyIndexes) {
            AttachWorkers(env, info.ControllerId, {base, other, index});
        } else {
            AttachWorkers(env, info.ControllerId, {base, other});
        }

        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(other, legacyFirst ? schema : legacy));
        if (emptyIndexes && legacyFirst) {
            runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        }

        for (ui32 i = 0; i < 2; ++i) {
            const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            const bool isBase = TWorkerId::Parse(release->Get()->Record.GetWorker()) == base;
            UNIT_ASSERT_VALUES_EQUAL(release->Get()->Record.GetSchema().HasIndexes(), isBase != legacyFirst);
        }

        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), !emptyIndexes);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize(), emptyIndexes ? 2 : 3);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(base, legacyFirst ? legacy : schema, true));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, {base, other});
        const auto recovered = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(recovered->Get()->Record.GetApplied());
        UNIT_ASSERT_VALUES_EQUAL(recovered->Get()->Record.GetSchema().HasIndexes(), !legacyFirst);

        CompleteSchemaChange(env, info.ControllerId, other, legacyFirst ? schema : legacy);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(base, legacyFirst ? legacy : schema, false, true));
        const auto completed = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(completed->Get()->Record.GetCompleted());
    }

    Y_UNIT_TEST(RecoversLegacyBarrierWithEmptyIndexMetadata) {
        CheckLegacyIndexMetadataBarrier(true, true);
    }

    Y_UNIT_TEST(RecoversLegacyBarrierWithRetainedIndexMetadata) {
        CheckLegacyIndexMetadataBarrier(false, true);
    }

    Y_UNIT_TEST(MixedWorkersAcceptLegacyReportAfterIndexMetadata) {
        CheckLegacyIndexMetadataBarrier(true, false);
    }

    Y_UNIT_TEST(RecoversEstablishedLegacyDropIndexBarrier) {
        TEnv env(MakeIndexReplicationFlags());
        const auto info = StartReplication(env, 1, "root@builtin", true, true);
        auto& runtime = env.GetRuntime();
        const auto [base, index] = AttachBaseAndIndexWorkers(env, info);
        DescribeReplication(env, info);

        const auto pipeService = MakePipePerNodeCacheID(false);
        const auto pipeCache = runtime.GetLocalServiceId(pipeService);
        const auto gate = runtime.Register(new TSchemaDescribeGate(
            pipeCache, env.GetSender(), env.GetPathId("/Root/replica1")));
        runtime.RegisterService(pipeService, gate);
        auto schema = MakeSchemaChange(100, 10, 2, false);
        schema.MutableIndexes();
        auto legacy = schema;
        legacy.ClearIndexes();

        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(base, legacy));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), 1);

        // Recover after collection with a persisted legacy Altering barrier.
        RestartController(env, info.ControllerId);
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);

        AttachWorkers(env, info.ControllerId, {base, index});
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(base, schema));
        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), index);
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);

        runtime.RegisterService(pipeService, pipeCache);
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TSchemaDescribeGate::Release));
        const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(release->Get()->Record.GetWorker()), base);
        UNIT_ASSERT(release->Get()->Record.GetSchema().HasIndexes());
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), 0);

        CompleteSchemaChange(env, info.ControllerId, base, schema);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());
    }

    Y_UNIT_TEST(RecoversEstablishedLegacyAsyncIndexDrop) {
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        flags.SetEnableAsyncIndexReplication(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        TEnv env(flags);
        const auto info = StartReplication(env, 1, "root@builtin", false, true,
            NKikimrSchemeOp::EIndexTypeGlobalAsync);
        auto& runtime = env.GetRuntime();
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());

        AttachWorkers(env, info.ControllerId, {worker});
        DescribeReplication(env, info);

        const auto pipeService = MakePipePerNodeCacheID(false);
        const auto pipeCache = runtime.GetLocalServiceId(pipeService);
        const auto gate = runtime.Register(new TSchemaDescribeGate(
            pipeCache, env.GetSender(), env.GetPathId("/Root/replica1")));
        runtime.RegisterService(pipeService, gate);
        auto schema = MakeSchemaChange(100, 10, 2, false);
        schema.MutableIndexes();
        auto legacy = schema;
        legacy.ClearIndexes();

        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, legacy));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);

        RestartController(env, info.ControllerId);
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);

        AttachWorkers(env, info.ControllerId, {worker});
        // There is no IndexTable target to remove for an async index.
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);

        runtime.RegisterService(pipeService, pipeCache);
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TSchemaDescribeGate::Release));
        const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(release->Get()->Record.GetWorker()), worker);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), 0);

        CompleteSchemaChange(env, info.ControllerId, worker, schema);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());
    }

    Y_UNIT_TEST(EstablishedLegacyAsyncIndexMetadataAfterApply) {
        for (const bool dropIndex : {false, true}) {
            TFeatureFlags flags;
            flags.SetEnableChangefeedsOnIndexTables(true);
            flags.SetEnableAsyncIndexReplication(true);
            flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
            TEnv env(flags);
            const auto info = StartReplication(env, 1, "root@builtin", false, true,
                NKikimrSchemeOp::EIndexTypeGlobalAsync);
            auto& runtime = env.GetRuntime();
            const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
            const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());

            AttachWorkers(env, info.ControllerId, {worker});
            DescribeReplication(env, info);

            auto schema = MakeSchemaChange();
            schema.MutableIndexes();
            if (!dropIndex) {
                auto* retained = schema.MutableIndexes()->AddItems();
                retained->SetName("by_value");
                retained->SetType("GlobalAsync");
                retained->AddIndexColumns("value");
            }

            auto legacy = schema;
            legacy.ClearIndexes();

            env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, legacy));
            runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            WaitForColumnCount(env, "/Root/replica1", 3);
            UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1")
                .GetPathDescription().GetTable().TableIndexesSize(), 1);

            const auto pipeService = MakePipePerNodeCacheID(false);
            const auto pipeCache = runtime.GetLocalServiceId(pipeService);
            TActorId gate;
            if (!dropIndex) {
                gate = runtime.Register(new TSchemaDescribeGate(pipeCache, env.GetSender(),
                    env.GetPathId("/Root/replica1")));
                runtime.RegisterService(pipeService, gate);
            }

            env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema));
            if (!dropIndex) {
                UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
                    TSchemaDescribeGate::Blocked);
                NKikimrMiniKQL::TResult result;
                UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, info.ControllerId, Sprintf(R"((
                    (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
                    (return (AsList (SetResult 'Barrier (SelectRow 'Targets key '('DstAlterTxId)))))
                ))", worker.ReplicationId(), worker.TargetId()), result), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(result.GetValue().GetStruct(0).GetOptional().GetOptional()
                    .GetStruct(0).GetOptional().GetUint64(), 0);

                RestartController(env, info.ControllerId);
                UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
                    TSchemaDescribeGate::Blocked);

                AttachWorkers(env, info.ControllerId, {worker});
                runtime.RegisterService(pipeService, pipeCache);
                env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TSchemaDescribeGate::Release));
            }

            const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(release->Get()->Record.GetWorker()), worker);
            UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1")
                .GetPathDescription().GetTable().TableIndexesSize(), dropIndex ? 0 : 1);

            CompleteSchemaChange(env, info.ControllerId, worker, schema);
            UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());
        }
    }

    Y_UNIT_TEST(CompletedWorkersSurviveEstablishedDropReconciliation) {
        TEnv env(MakeIndexReplicationFlags());
        const auto info = StartReplication(env, 1, "root@builtin", false, true);
        auto& runtime = env.GetRuntime();
        const auto [base, index] = AttachBaseAndIndexWorkers(env, info);
        const auto other = RegisterSecondWorker(env, info.ControllerId, base);

        auto schema = MakeSchemaChange();
        schema.MutableIndexes();
        auto legacy = schema;
        legacy.ClearIndexes();

        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(base, legacy));
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(other, legacy));
        for (ui32 i = 0; i < 2; ++i) {
            runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        }

        WaitForColumnCount(env, "/Root/replica1", 3);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), 1);

        // One partition has discarded the barrier. The other has crossed its
        // durable topic offset and can now replay only Completed, not Applied.
        CompleteSchemaChange(env, info.ControllerId, base, legacy);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(other, legacy, true));
        const auto applied = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(applied->Get()->Record.GetApplied());

        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(other, schema, false, true));
        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), index);
        for (ui32 i = 0; i < 2; ++i) {
            const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            UNIT_ASSERT(!release->Get()->Record.GetApplied());
            UNIT_ASSERT(!release->Get()->Record.GetCompleted());
        }

        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), 0);

        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(other, schema, false, true));
        const auto completed = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(completed->Get()->Record.GetCompleted());

        auto next = MakeSchemaChange(200, 10, 3);
        next.MutableIndexes();

        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(base, next));
        DescribeReplication(env, info);
        NKikimrMiniKQL::TResult result;
        UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, info.ControllerId, Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (SetResult 'Barrier (SelectRow 'Targets key '('SchemaBarrierPhase)))))
        ))", base.ReplicationId(), base.TargetId()), result), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result.GetValue().GetStruct(0).GetOptional().GetOptional()
            .GetStruct(0).GetOptional().GetUint32(), 1); // Collecting a newer barrier
    }

    Y_UNIT_TEST(DropIndexDecisionSurvivesRestartWhileCollectingReports) {
        TEnv env(MakeIndexReplicationFlags());

        const auto info = StartReplication(env, 1, "root@builtin", true, true);
        auto& runtime = env.GetRuntime();
        const auto [base, index] = AttachBaseAndIndexWorkers(env, info);
        const auto other = RegisterSecondWorker(env, info.ControllerId, base);
        auto schema = MakeSchemaChange(100, 10, 2, false);
        schema.MutableIndexes();

        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(base, schema));
        runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), 1);

        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, {base, other});
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(other, schema));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), 0);

        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        env.Send<TEvService::TEvTxIdResult>(info.ControllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}));
        SendHeartbeat(env, info.ControllerId, base, TRowVersion(10000, 0));
        SendHeartbeat(env, info.ControllerId, other, TRowVersion(10000, 0));
        const auto commit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(commit->Get()->Record.GetTransaction().GetCommitWrites().TablesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(commit->Get()->Record.GetTransaction().GetCommitWrites().GetTables(0).GetTablePath(), "/Root/replica1");

        runtime.RegisterService(MakeTxProxyID(), txProxy);
    }

    Y_UNIT_TEST(LastGlobalCommitCompletesBeforeTableChangeStopAndRestart) {
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        auto& runtime = env.GetRuntime();
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());

        AttachWorkers(env, info.ControllerId, {worker});
        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto assigned = env.Send<TEvService::TEvTxIdResult>(info.ControllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}));
        const auto writeTxId = assigned->Get()->Record.GetVersionTxIds(0).GetTxId();

        SendHeartbeat(env, info.ControllerId, worker, TRowVersion(10000, 0));
        const auto commit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());

        const auto pipeService = MakePipePerNodeCacheID(false);
        const auto pipeCache = runtime.GetLocalServiceId(pipeService);
        const auto gate = runtime.Register(new TSchemaDescribeGate(
            pipeCache, env.GetSender(), env.GetPathId("/Root/replica1")));
        runtime.RegisterService(pipeService, gate);
        auto schema = MakeSchemaChange(11000, 10, 2);
        schema.MutableIndexes();

        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);

        auto success = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>();
        success->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);

        runtime.Send(new IEventHandle(commit->Sender, env.GetSender(), success.Release(), 0, writeTxId));
        DescribeReplication(env, info);
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TSchemaDescribeGate::Release));
        // The preflight stopped before the table change, but the last assignment is gone.
        // Stop its replacement before DDL to inspect and recover that state.
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);
        NKikimrMiniKQL::TResult result;
        UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, info.ControllerId, Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (SetResult 'Barrier (SelectRow 'Targets key '('SchemaBarrierPhase)))))
        ))", worker.ReplicationId(), worker.TargetId()), result), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result.GetValue().GetStruct(0).GetOptional().GetOptional()
            .GetStruct(0).GetOptional().GetUint32(), 2); // Altering
        RestartController(env, info.ControllerId);
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);

        AttachWorkers(env, info.ControllerId, {worker});
        runtime.RegisterService(pipeService, pipeCache);
        runtime.RegisterService(MakeTxProxyID(), txProxy);
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TSchemaDescribeGate::Release));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        WaitForColumnCount(env, "/Root/replica1", 3);
        CompleteSchemaChange(env, info.ControllerId, worker, schema);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());
    }

    Y_UNIT_TEST(ShouldCommitWriteTxOnAllTargetsWhenAlterResumesAfterRestart) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();
        const auto firstRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto secondRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto first = TWorkerId::Parse(firstRun->Get()->Record.GetWorker());
        const auto second = TWorkerId::Parse(secondRun->Get()->Record.GetWorker());
        const auto replica = env.GetPathId("/Root/replica1");
        const bool firstWritesReplica = TPathId::FromProto(firstRun->Get()->Record
            .GetCommand().GetLocalTableWriter().GetPathId()) == replica;
        const auto worker = firstWritesReplica ? first : second;
        AttachWorkers(env, controllerId, {first, second});
        for (const auto& target : {first, second}) {
            SendHeartbeat(env, controllerId, target, TRowVersion(50, 0));
        }
        DescribeReplication(env, info);

        const auto assigned = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}));
        const auto writeTxId = assigned->Get()->Record.GetVersionTxIds(0).GetTxId();
        UNIT_ASSERT(writeTxId);

        const auto pipeService = MakePipePerNodeCacheID(false);
        const auto pipeCache = runtime.GetLocalServiceId(pipeService);
        const auto gate = runtime.Register(new TSchemaDescribeGate(pipeCache, env.GetSender(), replica));
        runtime.RegisterService(pipeService, gate);
        auto schema = MakeSchemaChange();
        schema.MutableIndexes();
        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TSchemaDescribeGate::Release));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);

        const auto later = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(19000, 0)}));
        UNIT_ASSERT_VALUES_UNEQUAL(later->Get()->Record.GetVersionTxIds(0).GetTxId(), writeTxId);

        // when
        RestartController(env, controllerId);

        // then
        const auto resumed = runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(resumed->Get()->Tag, TSchemaDescribeGate::Blocked);
        AttachWorkers(env, controllerId, {first, second});
        DescribeReplication(env, info);
        runtime.RegisterService(pipeService, pipeCache);
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TSchemaDescribeGate::Release));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        WaitForColumnCount(env, "/Root/replica1", 3);
        CompleteSchemaChange(env, controllerId, worker, schema);

        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        SendHeartbeat(env, controllerId, first, TRowVersion(10000, 0));
        SendHeartbeat(env, controllerId, second, TRowVersion(10000, 0));
        const auto commit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        const auto& writes = commit->Get()->Record.GetTransaction().GetCommitWrites();
        UNIT_ASSERT_VALUES_EQUAL(writes.GetWriteTxId(), writeTxId);
        UNIT_ASSERT_VALUES_EQUAL(writes.TablesSize(), 2);
        runtime.RegisterService(MakeTxProxyID(), txProxy);
        runtime.Send(commit->Forward(txProxy));
        WaitForAppliedSchemaBarrier(env, controllerId, worker);
    }

    Y_UNIT_TEST(ShouldApplyLegacySchemaBarrierWhileLaterWriteTxIsOpen) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, controllerId, {worker});
        DescribeReplication(env, info);

        const auto earlier = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}));
        const auto earlierId = earlier->Get()->Record.GetVersionTxIds(0).GetTxId();
        UNIT_ASSERT(earlierId);

        const auto pipeService = MakePipePerNodeCacheID(false);
        const auto pipeCache = runtime.GetLocalServiceId(pipeService);
        const auto gate = runtime.Register(new TSchemaDescribeGate(
            pipeCache, env.GetSender(), env.GetPathId("/Root/replica1")));
        runtime.RegisterService(pipeService, gate);
        const auto schema = MakeSchemaChange(11000, 10, 2);
        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);

        // when
        const auto later = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(19000, 0)}));
        const auto laterId = later->Get()->Record.GetVersionTxIds(0).GetTxId();
        UNIT_ASSERT(laterId);
        UNIT_ASSERT_VALUES_UNEQUAL(laterId, earlierId);

        // then
        runtime.RegisterService(pipeService, pipeCache);
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TSchemaDescribeGate::Release));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, controllerId, worker, schema);

        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        SendHeartbeat(env, controllerId, worker, TRowVersion(15000, 0));
        const auto commit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(commit->Get()->Record.GetTransaction().GetCommitWrites().GetWriteTxId(), earlierId);
        runtime.RegisterService(MakeTxProxyID(), txProxy);
        runtime.Send(commit->Forward(txProxy));

        WaitForAppliedSchemaBarrier(env, controllerId, worker);
        const auto stillOpen = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(19000, 0)}));
        UNIT_ASSERT_VALUES_EQUAL(stillOpen->Get()->Record.GetVersionTxIds(0).GetTxId(), laterId);
    }

    Y_UNIT_TEST(GlobalAlterKeepsWriteTxIdsBeforeSchemaChangeForAllTargetCommits) {
        TEnv env;
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();

        const auto firstRun = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto secondRun = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto first = TWorkerId::Parse(firstRun->Get()->Record.GetWorker());
        const auto second = TWorkerId::Parse(secondRun->Get()->Record.GetWorker());
        const auto replica1 = env.GetPathId("/Root/replica1");
        const bool firstWritesReplica1 = TPathId::FromProto(firstRun->Get()->Record
            .GetCommand().GetLocalTableWriter().GetPathId()) == replica1;
        const auto barrierWorker = firstWritesReplica1 ? first : second;
        const auto siblingWorker = firstWritesReplica1 ? second : first;

        AttachWorkers(env, controllerId, {barrierWorker, siblingWorker});
        DescribeReplication(env, info);

        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto firstResult = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}));
        const auto firstTxId = firstResult->Get()->Record.GetVersionTxIds(0).GetTxId();
        SendHeartbeat(env, controllerId, barrierWorker, TRowVersion(10000, 0));
        SendHeartbeat(env, controllerId, siblingWorker, TRowVersion(10000, 0));
        const auto firstCommit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        auto firstSuccess = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>();
        firstSuccess->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        runtime.Send(new IEventHandle(firstCommit->Sender, env.GetSender(), firstSuccess.Release(), 0, firstTxId));
        UNIT_ASSERT(WaitFor([&] {
            return DescribeReplication(env, info)->Get()->Record.GetTransactions().assigned_size() == 0;
        }));

        // Allocate the later source interval first, making its write ID
        // numerically smaller than the earlier interval's ID.
        const auto laterResult = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(29000, 0)}));
        const auto laterTxId = laterResult->Get()->Record.GetVersionTxIds(0).GetTxId();
        const auto earlierResult = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(15000, 0)}));
        const auto earlierTxId = earlierResult->Get()->Record.GetVersionTxIds(0).GetTxId();
        UNIT_ASSERT(laterTxId);
        UNIT_ASSERT(earlierTxId);
        UNIT_ASSERT_VALUES_UNEQUAL(laterTxId, earlierTxId);

        const auto schema = MakeSchemaChange();
        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema));
        const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(release->Get()->Record.GetWorker()), barrierWorker);
        WaitForColumnCount(env, "/Root/replica1", 3);

        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema, true));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())
            ->Get()->Record.GetApplied());
        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema, false, true));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())
            ->Get()->Record.GetCompleted());

        RestartController(env, controllerId);
        AttachWorkers(env, controllerId, {barrierWorker, siblingWorker});
        DescribeReplication(env, info);

        RequestPause(env, info, 2000);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        const auto assignedVersion = TRowVersion(30000, 0);
        SendHeartbeat(env, controllerId, barrierWorker, assignedVersion);
        SendHeartbeat(env, controllerId, siblingWorker, assignedVersion);

        constexpr ui32 VerifyingPhase = 5;
        for (const auto writeTxId : {earlierTxId, laterTxId}) {
            const auto commit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
            const auto& commitWrites = commit->Get()->Record.GetTransaction().GetCommitWrites();
            UNIT_ASSERT_VALUES_EQUAL(commitWrites.GetWriteTxId(), writeTxId);
            UNIT_ASSERT_VALUES_EQUAL(commitWrites.TablesSize(), 2);
            NKikimrMiniKQL::TResult result;
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, controllerId, Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
                (return (AsList (SetResult 'Barrier (SelectRow 'Targets key '('SchemaBarrierPhase)))))
            ))", barrierWorker.ReplicationId(), barrierWorker.TargetId()), result), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result.GetValue().GetStruct(0).GetOptional().GetOptional()
                .GetStruct(0).GetOptional().GetUint32(), VerifyingPhase);

            auto success = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>();
            success->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
            runtime.Send(new IEventHandle(commit->Sender, env.GetSender(), success.Release(), 0, writeTxId));
        }

        for (ui32 i = 0; i < 2; ++i) {
            runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        }

        for (const auto& worker : {barrierWorker, siblingWorker}) {
            SendWorkerStopped(env, controllerId, worker);
        }

        WaitForPaused(env, info);
    }

    Y_UNIT_TEST(ShouldIgnoreSchemaReportWhileDoneWaitsForGlobalCommit) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, controllerId, {worker});

        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto txId = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}))->Get()->Record.GetVersionTxIds(0).GetTxId();
        SendHeartbeat(env, controllerId, worker, TRowVersion(10000, 0));
        const auto commit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        const auto done = env.Send<TEvController::TEvAlterReplicationResult>(controllerId, MakeDoneRequest(info, 3000));
        UNIT_ASSERT_VALUES_EQUAL(done->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);

        // when
        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, MakeSchemaChange()));
        const auto sameTxId = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}))->Get()->Record.GetVersionTxIds(0).GetTxId();
        UNIT_ASSERT_VALUES_EQUAL(sameTxId, txId);
        auto success = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>();
        success->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        runtime.Send(new IEventHandle(commit->Sender, env.GetSender(), success.Release(), 0, txId));

        // then
        UNIT_ASSERT_C(!GrabEdgeEventWithin<TEvService::TEvSchemaChangeResult>(env, TDuration::Seconds(1)),
            "DONE started a schema barrier while it waited only for a GLOBAL commit");
        UNIT_ASSERT_C(GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(30)),
            "DONE did not stop workers after the GLOBAL commit completed");
        SendWorkerStopped(env, controllerId, worker);
        AssertEventuallyDone(env, info);
        WaitForColumnCount(env, "/Root/replica1", 2);
    }

    Y_UNIT_TEST(ShouldCommitReadyGroupBeforeDoneWhenSchemaBarrierOutlastsDoneTimeout) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, controllerId, {worker});
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);

        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto schema = MakeSchemaChange();
        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        WaitForColumnCount(env, "/Root/replica1", 3);
        const auto done = env.Send<TEvController::TEvAlterReplicationResult>(controllerId, MakeDoneRequest(info, 3001));
        UNIT_ASSERT_VALUES_EQUAL(done->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        const auto txId = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}))->Get()->Record.GetVersionTxIds(0).GetTxId();
        Sleep(TDuration::Seconds(2));
        TControlBoard::SetValue(30, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);
        CompleteSchemaChange(env, controllerId, worker, schema);
        SendHeartbeat(env, controllerId, worker, TRowVersion(10000, 0));
        const auto commit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        auto overloaded = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>();
        overloaded->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ProxyShardOverloaded);

        // when
        runtime.Send(new IEventHandle(commit->Sender, env.GetSender(), overloaded.Release(), 0, txId));

        // then
        const auto retry = GrabEdgeEventWithin<TEvTxUserProxy::TEvProposeTransaction>(env, TDuration::Seconds(10));
        UNIT_ASSERT_C(retry, "DONE dropped a ready GLOBAL commit after a schema barrier outlasted its timeout");
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->Record.GetTransaction().GetCommitWrites().GetWriteTxId(), txId);
        UNIT_ASSERT_C(!GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(1)),
            "DONE stopped workers before the ready GLOBAL commit completed");
        auto success = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>();
        success->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        runtime.Send(new IEventHandle(retry->Sender, env.GetSender(), success.Release(), 0, txId));
        runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        SendWorkerStopped(env, controllerId, worker);
        AssertEventuallyDone(env, info);
    }

    Y_UNIT_TEST(ShouldNotResumeGlobalCommitsWhenDoneIsRequestedAgainAfterAlterStarts) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, controllerId, {worker});
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);

        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto firstTxId = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(5000, 0)}))->Get()->Record.GetVersionTxIds(0).GetTxId();
        env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(15000, 0)}));
        SendHeartbeat(env, controllerId, worker, TRowVersion(20000, 0));
        const auto commit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        const auto firstDone = env.Send<TEvController::TEvAlterReplicationResult>(controllerId, MakeDoneRequest(info, 3002));
        UNIT_ASSERT_VALUES_EQUAL(firstDone->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        Sleep(TDuration::Seconds(2));
        auto success = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>();
        success->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        runtime.Send(new IEventHandle(commit->Sender, env.GetSender(), success.Release(), 0, firstTxId));
        runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());

        // when
        const auto secondDone = env.Send<TEvController::TEvAlterReplicationResult>(controllerId, MakeDoneRequest(info, 3003));

        // then
        UNIT_ASSERT_VALUES_EQUAL(secondDone->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        UNIT_ASSERT_C(!GrabEdgeEventWithin<TEvTxUserProxy::TEvProposeTransaction>(env, TDuration::Seconds(2)),
            "A repeated DONE resumed GLOBAL commits after the destination ALTER had started");
        SendWorkerStopped(env, controllerId, worker);
        AssertEventuallyDone(env, info);
    }

    Y_UNIT_TEST(GlobalBarrierWithoutPendingWritesWaitsForFreshHeartbeat) {
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;

        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());

        AttachWorkers(env, controllerId, {worker});

        const auto schema = MakeSchemaChange();

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema));
        const auto release = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(release->Get()->Record.GetWorker()), worker);

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema, true));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema, false, true));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());

        RequestPause(env, info, 2001);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        SendHeartbeat(env, controllerId, worker, TRowVersion(101, 0));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        SendWorkerStopped(env, controllerId, worker);
        WaitForPaused(env, info);
    }

    Y_UNIT_TEST_TWIN(ShouldNotWaitForEndedParentWhenChildrenReportSchemaChange, Global) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", Global);
        const auto controllerId = info.ControllerId;
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto parent = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, controllerId, {parent});
        const auto children = EndWithChildren(env, controllerId, parent);
        AttachWorkers(env, controllerId, {children[0], children[1]});

        // when
        for (const auto& child : children) {
            env.SendAsync(controllerId, MakeSchemaChangeReport(child, MakeSchemaChange()));
        }

        // then
        UNIT_ASSERT(GrabReleasedWorkers(env, 2) == THashSet<TWorkerId>(children.begin(), children.end()));
        WaitForColumnCount(env, "/Root/replica1", 3);
    }

    Y_UNIT_TEST_TWIN(ShouldWaitForChildrenWhenTheyAreNotRegisteredYet, Global) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", Global);
        const auto controllerId = info.ControllerId;
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto parent = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, controllerId, {parent});
        const auto sibling = RegisterSecondWorker(env, controllerId, parent);
        const auto children = MakeChildren(parent);
        InstallRunWorkerBlocker(env, controllerId, {children[0], children[1]});
        SendDataEnd(env, controllerId, parent, children);

        // when
        env.SendAsync(controllerId, MakeSchemaChangeReport(sibling, MakeSchemaChange()));
        DescribeReplication(env, info);

        // then
        UNIT_ASSERT(!HasSchemaBarrierWorker(env, controllerId, parent));
        for (const auto& child : children) {
            UNIT_ASSERT(HasSchemaBarrierWorker(env, controllerId, child));
        }
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize(), 2);
    }

    Y_UNIT_TEST(ShouldNotWaitForEndedChildWhenGrandchildrenReportSchemaChange) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto parent = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, controllerId, {parent});
        const auto children = EndWithChildren(env, controllerId, parent);
        AttachWorkers(env, controllerId, {children[0], children[1]});
        const auto grandchildren = EndWithChildren(env, controllerId, children[0]);
        AttachWorkers(env, controllerId, {grandchildren[0], grandchildren[1]});
        const THashSet<TWorkerId> reading{children[1], grandchildren[0], grandchildren[1]};

        // when
        for (const auto& worker : reading) {
            env.SendAsync(controllerId, MakeSchemaChangeReport(worker, MakeSchemaChange()));
        }

        // then
        UNIT_ASSERT(GrabReleasedWorkers(env, 3) == reading);
        WaitForColumnCount(env, "/Root/replica1", 3);
    }

    Y_UNIT_TEST(ShouldNotWaitForRemovedChildWhenGrandchildrenReportSchemaChange) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto parent = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, controllerId, {parent});
        const auto children = EndWithChildren(env, controllerId, parent);
        AttachWorkers(env, controllerId, {children[0], children[1]});
        const auto grandchildren = EndWithChildren(env, controllerId, children[0]);
        AttachWorkers(env, controllerId, {grandchildren[0], grandchildren[1]});
        for (const auto& grandchild : grandchildren) {
            SendHeartbeat(env, controllerId, grandchild, TRowVersion(50, 0));
        }
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender())
            ->Get()->Record.GetWorker()), children[0]);
        SendWorkerStopped(env, controllerId, children[0]);
        DescribeReplication(env, info);
        const THashSet<TWorkerId> reading{children[1], grandchildren[0], grandchildren[1]};

        // when
        for (const auto& worker : reading) {
            env.SendAsync(controllerId, MakeSchemaChangeReport(worker, MakeSchemaChange()));
        }

        // then
        UNIT_ASSERT(GrabReleasedWorkers(env, 3) == reading);
        WaitForColumnCount(env, "/Root/replica1", 3);
    }

    Y_UNIT_TEST_TWIN(ShouldReplaceParentWithChildrenWhenParentEndsDuringCollection, Global) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", Global);
        const auto controllerId = info.ControllerId;
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto parent = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, controllerId, {parent});
        const auto sibling = RegisterSecondWorker(env, controllerId, parent);
        env.SendAsync(controllerId, MakeSchemaChangeReport(sibling, MakeSchemaChange()));
        DescribeReplication(env, info);

        // when
        const auto children = EndWithChildren(env, controllerId, parent);
        DescribeReplication(env, info);

        // then
        UNIT_ASSERT(!HasSchemaBarrierWorker(env, controllerId, parent));
        for (const auto& child : children) {
            UNIT_ASSERT(HasSchemaBarrierWorker(env, controllerId, child));
        }
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize(), 2);
    }

    Y_UNIT_TEST(ShouldAlterDestinationWhenChildrenReportAfterParentEndedDuringCollection) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto parent = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, controllerId, {parent});
        const auto sibling = RegisterSecondWorker(env, controllerId, parent);
        const auto schema = MakeSchemaChange();
        env.SendAsync(controllerId, MakeSchemaChangeReport(sibling, schema));
        DescribeReplication(env, info);
        const auto children = EndWithChildren(env, controllerId, parent);
        AttachWorkers(env, controllerId, {children[0], children[1]});

        // when
        for (const auto& child : children) {
            env.SendAsync(controllerId, MakeSchemaChangeReport(child, schema));
        }

        // then
        UNIT_ASSERT(GrabReleasedWorkers(env, 3) == THashSet<TWorkerId>({sibling, children[0], children[1]}));
        WaitForColumnCount(env, "/Root/replica1", 3);
    }

    Y_UNIT_TEST(ShouldCollectBarrierWhenParentEndsAfterChildrenReported) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto parent = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, controllerId, {parent});
        const auto children = EndWithChildren(env, controllerId, parent);
        RestartController(env, controllerId);
        AttachWorkers(env, controllerId, {parent, children[0], children[1]});
        for (const auto& child : children) {
            env.SendAsync(controllerId, MakeSchemaChangeReport(child, MakeSchemaChange()));
        }
        DescribeReplication(env, info);

        // when
        SendDataEnd(env, controllerId, parent, children);

        // then
        UNIT_ASSERT(GrabReleasedWorkers(env, 2) == THashSet<TWorkerId>(children.begin(), children.end()));
        WaitForColumnCount(env, "/Root/replica1", 3);
    }

    Y_UNIT_TEST(ShouldCollectRecoveredBarrierWhenChildDataEndIsReplayedFirst) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto parent = TWorkerId::Parse(run->Get()->Record.GetWorker());
        const auto sibling = RegisterSecondWorker(env, controllerId, parent);
        const auto schema = MakeSchemaChange();
        env.SendAsync(controllerId, MakeSchemaChangeReport(sibling, schema));
        UNIT_ASSERT(HasSchemaBarrierWorker(env, controllerId, parent));

        const auto children = MakeChildren(parent);
        const auto grandchildren = MakeChildren(children[0]);
        RestartController(env, controllerId);
        AttachWorkers(env, controllerId, {parent, sibling, children[0], children[1], grandchildren[0], grandchildren[1]});
        SendDataEnd(env, controllerId, children[0], grandchildren);
        SendDataEnd(env, controllerId, parent, children);

        UNIT_ASSERT(!HasSchemaBarrierWorker(env, controllerId, parent));
        UNIT_ASSERT(!HasSchemaBarrierWorker(env, controllerId, children[0]));
        const THashSet<TWorkerId> reading{sibling, children[1], grandchildren[0], grandchildren[1]};
        for (const auto& worker : reading) {
            UNIT_ASSERT(HasSchemaBarrierWorker(env, controllerId, worker));
        }

        env.SendAsync(controllerId, MakeSchemaChangeReport(children[1], schema));
        env.SendAsync(controllerId, MakeSchemaChangeReport(grandchildren[0], schema));
        DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize(), 2);

        // when
        env.SendAsync(controllerId, MakeSchemaChangeReport(grandchildren[1], schema));

        // then
        UNIT_ASSERT(GrabReleasedWorkers(env, 4) == reading);
        WaitForColumnCount(env, "/Root/replica1", 3);
    }

    Y_UNIT_TEST(ShouldPauseReplicationWhenReleasedParentIsRemoved) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto parent = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, controllerId, {parent});
        const auto schema = MakeSchemaChange();
        env.SendAsync(controllerId, MakeSchemaChangeReport(parent, schema));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(controllerId, MakeSchemaChangeReport(parent, schema, true));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())
            ->Get()->Record.GetApplied());
        const auto children = EndWithChildren(env, controllerId, parent);
        AttachWorkers(env, controllerId, {children[0], children[1]});
        for (const auto& child : children) {
            SendHeartbeat(env, controllerId, child, TRowVersion(101, 0));
        }
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender())
            ->Get()->Record.GetWorker()), parent);
        SendWorkerStopped(env, controllerId, parent);

        // when
        RequestPause(env, info, 2002);

        // then
        THashSet<TWorkerId> stopped;
        for (ui32 i = 0; i < children.size(); ++i) {
            const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
            stopped.insert(TWorkerId::Parse(stop->Get()->Record.GetWorker()));
        }
        UNIT_ASSERT(stopped == THashSet<TWorkerId>(children.begin(), children.end()));
    }

    Y_UNIT_TEST(PauseRestartsCompletedWorkerNeededForVerification) {
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();

        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());

        AttachWorkers(env, controllerId, {worker});

        const auto schema = MakeSchemaChange();

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema, true));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema, false, true));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())
            ->Get()->Record.GetCompleted());

        // The handshake is complete, but no post-DDL heartbeat was reported.
        env.SendAsync(controllerId, new TEvService::TEvWorkerStatus(worker,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "reader failed"));
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());

        RequestPause(env, info, 2002);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), worker);

        SendWorkerStopped(env, controllerId, worker);

        const auto replacement = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(replacement->Get()->Record.GetWorker()), worker);

        AttachWorkers(env, controllerId, {worker});
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        SendHeartbeat(env, controllerId, worker, TRowVersion(101, 0));
        const auto finalStop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(finalStop->Get()->Record.GetWorker()), worker);

        SendWorkerStopped(env, controllerId, worker);
        WaitForPaused(env, info);
    }

    Y_UNIT_TEST(PauseRecoversFailedSiblingNeededForVerification) {
        TEnv env;
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();

        const auto firstRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto secondRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto barrierWorker = TWorkerId::Parse(firstRun->Get()->Record.GetWorker());
        const auto siblingWorker = TWorkerId::Parse(secondRun->Get()->Record.GetWorker());
        UNIT_ASSERT_VALUES_UNEQUAL(barrierWorker.TargetId(), siblingWorker.TargetId());

        AttachWorkers(env, controllerId, {barrierWorker, siblingWorker});
        DescribeReplication(env, info);

        const auto schema = MakeSchemaChange();

        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema));
        const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(release->Get()->Record.GetWorker()), barrierWorker);

        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema, true));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema, false, true));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())
            ->Get()->Record.GetCompleted());

        // The sibling has no schema barrier, but its heartbeat is still
        // required to move the changed target out of Verifying.
        env.SendAsync(controllerId, new TEvService::TEvWorkerStatus(siblingWorker,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "reader failed"));
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());

        RequestPause(env, info, 2003);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), siblingWorker);

        SendWorkerStopped(env, controllerId, siblingWorker);

        const auto replacement = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(replacement->Get()->Record.GetWorker()), siblingWorker);

        AttachWorkers(env, controllerId, {barrierWorker, siblingWorker});
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        SendHeartbeat(env, controllerId, barrierWorker, TRowVersion(101, 0));
        SendHeartbeat(env, controllerId, siblingWorker, TRowVersion(101, 0));
        THashSet<TWorkerId> stopped;
        for (ui32 i = 0; i < 2; ++i) {
            const auto finalStop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
            stopped.insert(TWorkerId::Parse(finalStop->Get()->Record.GetWorker()));
        }

        UNIT_ASSERT(stopped.contains(barrierWorker));
        UNIT_ASSERT(stopped.contains(siblingWorker));
        for (const auto& worker : {barrierWorker, siblingWorker}) {
            SendWorkerStopped(env, controllerId, worker);
        }

        WaitForPaused(env, info);
    }

    Y_UNIT_TEST(ShouldNotRecreateRemovedWorkerRowWhenBarrierResetsHeartbeats) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto [barrierWorker, removedWorker] = AttachWorkersOfTwoTargets(env, info);
        QueueWorkerRemoval(env, info.ControllerId, removedWorker);
        EraseWorkerRow(env, info.ControllerId, removedWorker);

        // when
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(barrierWorker, MakeSchemaChange()));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());

        // then
        UNIT_ASSERT(!ReadWorkerHeartbeatStep(env, info.ControllerId, removedWorker));
    }

    Y_UNIT_TEST(ShouldResetHeartbeatOfQueuedWorkerWhenBarrierResetsHeartbeats) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto [barrierWorker, queuedWorker] = AttachWorkersOfTwoTargets(env, info);
        SendHeartbeat(env, info.ControllerId, queuedWorker, TRowVersion(50, 0));
        DescribeReplication(env, info);
        UNIT_ASSERT(ReadWorkerHeartbeatStep(env, info.ControllerId, queuedWorker) == 50u);
        QueueWorkerRemoval(env, info.ControllerId, queuedWorker);

        // when
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(barrierWorker, MakeSchemaChange()));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());

        // then
        UNIT_ASSERT(ReadWorkerHeartbeatStep(env, info.ControllerId, queuedWorker) == 0u);
    }

    Y_UNIT_TEST(PauseRecoversFailedSiblingWhileCollectingSchemaReports) {
        TEnv env;
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();

        const auto firstRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto secondRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto replica1 = env.GetPathId("/Root/replica1");
        const bool firstWritesReplica1 = TPathId::FromProto(firstRun->Get()->Record
            .GetCommand().GetLocalTableWriter().GetPathId()) == replica1;
        const auto first = TWorkerId::Parse((firstWritesReplica1 ? firstRun : secondRun)
            ->Get()->Record.GetWorker());
        const auto other = TWorkerId::Parse((firstWritesReplica1 ? secondRun : firstRun)
            ->Get()->Record.GetWorker());
        UNIT_ASSERT_VALUES_UNEQUAL(first.TargetId(), other.TargetId());

        const auto second = RegisterSecondWorker(env, controllerId, first);

        AttachWorkers(env, controllerId, {first, second, other});
        DescribeReplication(env, info);

        const auto schema = MakeSchemaChange();

        env.SendAsync(controllerId, MakeSchemaChangeReport(first, schema));
        DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1")
            .GetPathDescription().GetTable().ColumnsSize(), 2);

        env.SendAsync(controllerId, new TEvService::TEvWorkerStatus(other,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "reader failed"));
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());

        RequestPause(env, info, 2006);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), other);

        SendWorkerStopped(env, controllerId, other);
        const auto replacement = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(replacement->Get()->Record.GetWorker()), other);

        AttachWorkers(env, controllerId, {first, second, other});

        // The barrier is still Collecting; the second partition now starts DDL.
        env.SendAsync(controllerId, MakeSchemaChangeReport(second, schema));
        THashSet<TWorkerId> released;
        for (ui32 i = 0; i < 2; ++i) {
            const auto result = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            released.insert(TWorkerId::Parse(result->Get()->Record.GetWorker()));
        }

        UNIT_ASSERT(released.contains(first));
        UNIT_ASSERT(released.contains(second));

        WaitForColumnCount(env, "/Root/replica1", 3);

        for (const auto& worker : {first, second}) {
            env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema, true));
            runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            env.SendAsync(controllerId, MakeSchemaChangeReport(worker, schema, false, true));
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())
                ->Get()->Record.GetCompleted());
        }

        for (const auto& worker : {first, second, other}) {
            SendHeartbeat(env, controllerId, worker, TRowVersion(101, 0));
        }

        THashSet<TWorkerId> stopped;
        for (ui32 i = 0; i < 3; ++i) {
            const auto finalStop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
            stopped.insert(TWorkerId::Parse(finalStop->Get()->Record.GetWorker()));
        }

        UNIT_ASSERT(stopped.contains(first));
        UNIT_ASSERT(stopped.contains(second));
        UNIT_ASSERT(stopped.contains(other));
        for (const auto& worker : {first, second, other}) {
            SendWorkerStopped(env, controllerId, worker);
        }

        WaitForPaused(env, info);
    }

    Y_UNIT_TEST(PauseRecoversFailedSiblingBeforeDestinationDdl) {
        TEnv env;
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();

        const auto firstRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto secondRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto replica1 = env.GetPathId("/Root/replica1");
        const bool firstWritesReplica1 = TPathId::FromProto(firstRun->Get()->Record
            .GetCommand().GetLocalTableWriter().GetPathId()) == replica1;
        const auto barrierWorker = TWorkerId::Parse((firstWritesReplica1 ? firstRun : secondRun)
            ->Get()->Record.GetWorker());
        const auto siblingWorker = TWorkerId::Parse((firstWritesReplica1 ? secondRun : firstRun)
            ->Get()->Record.GetWorker());

        AttachWorkers(env, controllerId, {barrierWorker, siblingWorker});
        DescribeReplication(env, info);

        const auto assigned = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(100, 0)}));
        UNIT_ASSERT(assigned->Get()->Record.GetVersionTxIds(0).GetTxId());

        const auto boundary = TRowVersion::FromProto(assigned->Get()->Record.GetVersionTxIds(0).GetVersion());

        const auto pipeService = MakePipePerNodeCacheID(false);
        const auto pipeCache = runtime.GetLocalServiceId(pipeService);
        const auto gate = runtime.Register(new TSchemaDescribeGate(pipeCache, env.GetSender(), replica1));
        runtime.RegisterService(pipeService, gate);

        const auto schema = MakeSchemaChange();

        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())
            ->Get()->Tag, TSchemaDescribeGate::Blocked);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1")
            .GetPathDescription().GetTable().ColumnsSize(), 2);

        env.SendAsync(controllerId, new TEvService::TEvWorkerStatus(siblingWorker,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "reader failed"));
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());

        RequestPause(env, info, 2004);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), siblingWorker);

        SendWorkerStopped(env, controllerId, siblingWorker);
        const auto replacement = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(replacement->Get()->Record.GetWorker()), siblingWorker);

        AttachWorkers(env, controllerId, {barrierWorker, siblingWorker});

        // DDL is still blocked; recovery must not wait for Verifying.
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1")
            .GetPathDescription().GetTable().ColumnsSize(), 2);

        runtime.RegisterService(pipeService, pipeCache);
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TSchemaDescribeGate::Release));

        const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(release->Get()->Record.GetWorker()), barrierWorker);

        WaitForColumnCount(env, "/Root/replica1", 3);
        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema, true));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema, false, true));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())
            ->Get()->Record.GetCompleted());

        SendHeartbeat(env, controllerId, barrierWorker, boundary);
        SendHeartbeat(env, controllerId, siblingWorker, boundary);
        for (ui32 i = 0; i < 2; ++i) {
            runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        }

        for (const auto& worker : {barrierWorker, siblingWorker}) {
            SendWorkerStopped(env, controllerId, worker);
        }

        WaitForPaused(env, info);
    }

    Y_UNIT_TEST(PauseRecoversFreshSiblingNeededForWriteTxBeforeSchemaChange) {
        TEnv env;
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto controllerId = info.ControllerId;
        auto& runtime = env.GetRuntime();

        const auto firstRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto secondRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto barrierWorker = TWorkerId::Parse(firstRun->Get()->Record.GetWorker());
        const auto siblingWorker = TWorkerId::Parse(secondRun->Get()->Record.GetWorker());
        UNIT_ASSERT_VALUES_UNEQUAL(barrierWorker.TargetId(), siblingWorker.TargetId());

        AttachWorkers(env, controllerId, {barrierWorker, siblingWorker});
        DescribeReplication(env, info);

        const auto assigned = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(15000, 0)}));
        const auto& assignedBeforeSchemaChange = assigned->Get()->Record.GetVersionTxIds(0);
        UNIT_ASSERT(assignedBeforeSchemaChange.GetTxId());

        const auto boundaryBeforeSchemaChange = TRowVersion::FromProto(assignedBeforeSchemaChange.GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(boundaryBeforeSchemaChange, TRowVersion(20000, 0));

        const auto schema = MakeSchemaChange();

        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema));
        const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(release->Get()->Record.GetWorker()), barrierWorker);

        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema, true));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(controllerId, MakeSchemaChangeReport(barrierWorker, schema, false, true));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())
            ->Get()->Record.GetCompleted());

        // This is newer than the schema but too old to commit the ID from before the schema change.
        SendHeartbeat(env, controllerId, siblingWorker, TRowVersion(10000, 0));
        DescribeReplication(env, info);
        env.SendAsync(controllerId, new TEvService::TEvWorkerStatus(siblingWorker,
            NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "reader failed"));
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());

        RequestPause(env, info, 2005);
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), siblingWorker);

        SendWorkerStopped(env, controllerId, siblingWorker);

        const auto replacement = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(replacement->Get()->Record.GetWorker()), siblingWorker);

        AttachWorkers(env, controllerId, {barrierWorker, siblingWorker});
        UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasStandBy());

        SendHeartbeat(env, controllerId, barrierWorker, boundaryBeforeSchemaChange);
        SendHeartbeat(env, controllerId, siblingWorker, boundaryBeforeSchemaChange);
        THashSet<TWorkerId> stopped;
        for (ui32 i = 0; i < 2; ++i) {
            const auto finalStop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
            stopped.insert(TWorkerId::Parse(finalStop->Get()->Record.GetWorker()));
        }

        UNIT_ASSERT(stopped.contains(barrierWorker));
        UNIT_ASSERT(stopped.contains(siblingWorker));
        for (const auto& worker : {barrierWorker, siblingWorker}) {
            SendWorkerStopped(env, controllerId, worker);
        }

        WaitForPaused(env, info);
    }

    Y_UNIT_TEST(GlobalBackToBackSchemaChangesProgressDuringVerification) {
        TEnv env;
        const auto info = StartReplication(env, 1, "root@builtin", true);
        const auto controllerId = info.ControllerId;

        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());

        AttachWorkers(env, controllerId, {worker});

        const auto txIdResult = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(100, 0)}));
        UNIT_ASSERT(txIdResult->Get()->Record.GetVersionTxIds(0).GetTxId());

        const auto addColumn = MakeSchemaChange();
        const auto dropColumn = MakeSchemaChange(200, 20, 3, false);

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, addColumn));
        auto release = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(release->Get()->Record.GetSchema().SerializeAsString(),
            addColumn.SerializeAsString());

        // A newer record proves a post-DDL boundary but remains parked until
        // the current data-plane barrier is fully completed.
        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, dropColumn));
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1")
            .GetPathDescription().GetTable().ColumnsSize(), 3);

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, addColumn, true));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, addColumn, false, true));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());

        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, dropColumn));
        release = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(release->Get()->Record.GetSchema().SerializeAsString(),
            dropColumn.SerializeAsString());
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1")
            .GetPathDescription().GetTable().ColumnsSize(), 2);
    }

    Y_UNIT_TEST(WaitsForCompleteMembershipAndReleasesDuplicateReport) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        const auto info = StartReplication(env, 1, "");
        const auto controllerId = info.ControllerId;
        const auto initialGeneration = info.Generation;

        // The production target registar supplies the first root-partition
        // worker.  Its command is also the authoritative replication/target
        // identity for the test.
        const auto firstRun = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto first = TWorkerId::Parse(firstRun->Get()->Record.GetWorker());
        // Register a second root partition through the controller's normal
        // durable worker-registration transaction before either report.
        const auto second = RegisterSecondWorker(env, controllerId, first);

        const auto schema = MakeSchemaChange();

        env.SendAsync(controllerId, MakeSchemaChangeReport(first, schema));

        // A single report must not begin DDL. The destination still lacks the
        // requested column until every worker in the durable roster reports.
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize(), 2);

        // Drain the first report transaction, then restart the controller
        // while it is still collecting. The second report must complete the
        // same persisted member set rather than replacing it with only the
        // worker that survived in memory.
        DescribeReplication(env, info);
        const auto recoveredGeneration = RestartController(env, controllerId);
        UNIT_ASSERT(recoveredGeneration > initialGeneration);

        AttachWorkers(env, controllerId, {first, second});

        env.SendAsync(controllerId, MakeSchemaChangeReport(second, schema));

        const auto appliedFirst = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        const auto appliedFirstId = TWorkerId::Parse(appliedFirst->Get()->Record.GetWorker());
        UNIT_ASSERT(appliedFirstId == first || appliedFirstId == second);
        UNIT_ASSERT_VALUES_EQUAL(appliedFirst->Get()->Record.GetSchema().SerializeAsString(), schema.SerializeAsString());

        const auto appliedSecond = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        const auto appliedSecondId = TWorkerId::Parse(appliedSecond->Get()->Record.GetWorker());
        UNIT_ASSERT(appliedSecondId == first || appliedSecondId == second);
        UNIT_ASSERT_VALUES_UNEQUAL(appliedFirstId, appliedSecondId);

        const auto destinationDescription = env.GetDescription("/Root/replica1");
        const auto& destination = destinationDescription.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(destination.ColumnsSize(), 3);

        env.SendAsync(controllerId, MakeSchemaChangeReport(first, schema, true));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());

        const auto appliedGeneration = RestartController(env, controllerId);
        UNIT_ASSERT(appliedGeneration > recoveredGeneration);

        AttachWorkers(env, controllerId, {first, second});
        const auto restored = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(restored->Get()->Record.GetApplied());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(restored->Get()->Record.GetWorker()), first);

        // A service that restarted with no workers subsequently boots this
        // worker and acknowledges STATUS_RUNNING. That acknowledgement must
        // receive the durable recovery release, not only the initial status
        // worker list.
        auto running = MakeHolder<TEvService::TEvWorkerStatus>(
            first, NKikimrReplication::TEvWorkerStatus::STATUS_RUNNING);

        env.SendAsync(controllerId, running.Release());
        const auto replayed = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(replayed->Get()->Record.GetApplied());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(replayed->Get()->Record.GetWorker()), first);
        UNIT_ASSERT_VALUES_EQUAL(replayed->Get()->Record.GetSchema().SerializeAsString(), schema.SerializeAsString());

        env.SendAsync(controllerId, MakeSchemaChangeReport(second, schema, true));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());

        env.SendAsync(controllerId, MakeSchemaChangeReport(first, schema, false, true));
        auto completed = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(completed->Get()->Record.GetCompleted());

        env.SendAsync(controllerId, MakeSchemaChangeReport(second, schema, false, true));
        completed = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(completed->Get()->Record.GetCompleted());

        // A replay after APPLIED is an idempotent release: it must not start a
        // second DDL operation or change the durable schema.
        env.SendAsync(controllerId, MakeSchemaChangeReport(first, schema));
        const auto duplicate = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(duplicate->Get()->Record.GetWorker()), first);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize(), 3);

        // A later normalized snapshot can remove the previously added
        // column, but only after the earlier barrier was fully completed.
        const auto dropped = MakeSchemaChange(101, 11, 3, false);

        env.SendAsync(controllerId, MakeSchemaChangeReport(first, dropped));
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize(), 3);

        env.SendAsync(controllerId, MakeSchemaChangeReport(second, dropped));

        const auto dropFirst = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        const auto dropSecond = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT_VALUES_UNEQUAL(
            TWorkerId::Parse(dropFirst->Get()->Record.GetWorker()),
            TWorkerId::Parse(dropSecond->Get()->Record.GetWorker()));
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize(), 2);

        for (const auto& id : {first, second}) {
            env.SendAsync(controllerId, MakeSchemaChangeReport(id, dropped, true));
            env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            env.SendAsync(controllerId, MakeSchemaChangeReport(id, dropped, false, true));
            const auto completion = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            UNIT_ASSERT(completion->Get()->Record.GetCompleted());
        }

        // Different snapshots for one barrier are rejected rather than
        // allowing one worker's schema to determine destination DDL.
        const auto conflicting = MakeSchemaChange(102, 12, 4);

        env.SendAsync(controllerId, MakeSchemaChangeReport(first, conflicting));
        env.SendAsync(controllerId, MakeSchemaChangeReport(second, MakeSchemaChange(102, 12, 4, false)));

        const auto state = DescribeReplication(env, info);
        UNIT_ASSERT(state->Get()->Record.GetState().HasError());
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize(), 2);
    }
}

Y_UNIT_TEST_SUITE(InitialScanVisibility) {
    using namespace NTestHelpers;

    std::pair<TWorkerId, TWorkerId> AttachTwoCompleteWorkers(TTestEnv& env, const TReplicationTestInfo& info) {
        auto& runtime = env.GetRuntime();
        const auto first = TWorkerId::Parse(
            runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender())->Get()->Record.GetWorker());
        const auto second = TWorkerId::Parse(
            runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender())->Get()->Record.GetWorker());
        UNIT_ASSERT_VALUES_UNEQUAL(first.TargetId(), second.TargetId());
        AttachWorkers(env, info.ControllerId, {first, second});
        DescribeReplication(env, info);
        return {first, second};
    }

    ui64 AssignWriteTx(TTestEnv& env, ui64 controllerId, ui64 step) {
        const auto assigned = env.Send<TEvService::TEvTxIdResult>(controllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(step, 0)}));
        return assigned->Get()->Record.GetVersionTxIds(0).GetTxId();
    }

    void CheckFirstCommitIncludesEveryInitialScan(TTestEnv& env, const TReplicationTestInfo& info) {
        // given
        auto& runtime = env.GetRuntime();
        const auto [first, second] = AttachTwoCompleteWorkers(env, info);
        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto earlierScanTxId = AssignWriteTx(env, info.ControllerId, 5000);
        const auto laterScanTxId = AssignWriteTx(env, info.ControllerId, 15000);
        SendHeartbeat(env, info.ControllerId, first, TRowVersion(20000, 0));

        // when
        SendHeartbeat(env, info.ControllerId, second, TRowVersion(20000, 0));

        // then
        const auto commit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        const auto& writes = commit->Get()->Record.GetTransaction().GetCommitWrites();
        UNIT_ASSERT_VALUES_EQUAL(writes.GetWriteTxId(), earlierScanTxId);
        UNIT_ASSERT_VALUES_EQUAL(writes.GetWriteTxId(), laterScanTxId);
        UNIT_ASSERT_VALUES_EQUAL(writes.TablesSize(), 2);
        runtime.RegisterService(MakeTxProxyID(), txProxy);
    }

    Y_UNIT_TEST(ShouldCommitIndexWithBaseTableWhenInitialScansEndInDifferentIntervals) {
        TEnv env(MakeIndexReplicationFlags());
        CheckFirstCommitIncludesEveryInitialScan(env, StartReplication(env, 1, "root@builtin", true, true));
    }

    Y_UNIT_TEST(ShouldCommitTablesTogetherWhenInitialScansEndInDifferentIntervals) {
        TEnv env;
        CheckFirstCommitIncludesEveryInitialScan(env, StartReplication(env, 2, "root@builtin", true));
    }

    Y_UNIT_TEST(ShouldOpenSeparateWriteTxWhenEveryTargetHasHeartbeat) {
        // given
        TEnv env(MakeIndexReplicationFlags());
        const auto info = StartReplication(env, 1, "root@builtin", true, true);
        const auto [first, second] = AttachTwoCompleteWorkers(env, info);
        const auto scanTxId = AssignWriteTx(env, info.ControllerId, 5000);
        SendHeartbeat(env, info.ControllerId, first, TRowVersion(9000, 0));
        SendHeartbeat(env, info.ControllerId, second, TRowVersion(9000, 0));
        DescribeReplication(env, info);

        // when
        const auto nextTxId = AssignWriteTx(env, info.ControllerId, 15000);

        // then
        UNIT_ASSERT_VALUES_UNEQUAL(nextTxId, scanTxId);
    }

    Y_UNIT_TEST_TWIN(ShouldOpenSeparateWriteTxWhenFirstCommitIsProposed, Restart) {
        // given
        TEnv env(MakeIndexReplicationFlags());
        const auto info = StartReplication(env, 1, "root@builtin", true, true);
        auto& runtime = env.GetRuntime();
        const auto [first, second] = AttachTwoCompleteWorkers(env, info);
        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto proposedTxId = AssignWriteTx(env, info.ControllerId, 15000);
        SendHeartbeat(env, info.ControllerId, first, TRowVersion(20000, 0));
        SendHeartbeat(env, info.ControllerId, second, TRowVersion(20000, 0));
        runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        const auto children = EndWithChildren(env, info.ControllerId, first);
        if (Restart) {
            RestartController(env, info.ControllerId);
        }
        AttachWorkers(env, info.ControllerId, {first, second, children[0], children[1]});
        DescribeReplication(env, info);

        // when
        const auto nextTxId = AssignWriteTx(env, info.ControllerId, 25000);

        // then
        UNIT_ASSERT_VALUES_UNEQUAL(nextTxId, proposedTxId);
        runtime.RegisterService(MakeTxProxyID(), txProxy);
    }

    void CheckLaggingWorkerSharesFirstWriteTx(bool restart) {
        // given
        TEnv env(MakeIndexReplicationFlags());
        const auto info = StartReplication(env, 1, "root@builtin", true, true);
        auto& runtime = env.GetRuntime();
        const auto [base, index] = AttachBaseAndIndexWorkers(env, info);
        const auto lagging = RegisterSecondWorker(env, info.ControllerId, index);
        DescribeReplication(env, info);
        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto scanTxId = AssignWriteTx(env, info.ControllerId, 5000);
        SendHeartbeat(env, info.ControllerId, index, TRowVersion(20000, 0));
        SendHeartbeat(env, info.ControllerId, base, TRowVersion(20000, 0));
        UNIT_ASSERT(WaitFor([&] {
            return ReadWorkerHeartbeatStep(env, info.ControllerId, index) == 20000u
                && ReadWorkerHeartbeatStep(env, info.ControllerId, base) == 20000u;
        }));
        if (restart) {
            RestartController(env, info.ControllerId);
            AttachWorkers(env, info.ControllerId, {base, index, lagging});
            DescribeReplication(env, info);
        }
        const auto laggingTxId = AssignWriteTx(env, info.ControllerId, 15000);

        // when
        SendHeartbeat(env, info.ControllerId, lagging, TRowVersion(20000, 0));

        // then
        const auto commit = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        const auto& writes = commit->Get()->Record.GetTransaction().GetCommitWrites();
        UNIT_ASSERT_VALUES_EQUAL(writes.GetWriteTxId(), scanTxId);
        UNIT_ASSERT_VALUES_EQUAL(writes.GetWriteTxId(), laggingTxId);
        UNIT_ASSERT_VALUES_EQUAL(writes.TablesSize(), 2);
        runtime.RegisterService(MakeTxProxyID(), txProxy);
    }

    Y_UNIT_TEST_TWIN(ShouldShareWriteTxWithLaggingWorkerWhenEveryTargetHasHeartbeat, Restart) {
        CheckLaggingWorkerSharesFirstWriteTx(Restart);
    }

    Y_UNIT_TEST(ShouldJoinFirstWriteTxWhenLowerVersionArrivesAfterHeartbeatQuorum) {
        // given
        TEnv env(MakeIndexReplicationFlags());
        const auto info = StartReplication(env, 1, "root@builtin", true, true);
        const auto [first, second] = AttachTwoCompleteWorkers(env, info);
        const auto scanTxId = AssignWriteTx(env, info.ControllerId, 25000);
        SendHeartbeat(env, info.ControllerId, first, TRowVersion(10000, 0));
        SendHeartbeat(env, info.ControllerId, second, TRowVersion(30000, 0));
        UNIT_ASSERT(WaitFor([&] {
            return ReadWorkerHeartbeatStep(env, info.ControllerId, first) == 10000u
                && ReadWorkerHeartbeatStep(env, info.ControllerId, second) == 30000u;
        }));

        // when
        const auto lowerTxId = AssignWriteTx(env, info.ControllerId, 15000);

        // then
        UNIT_ASSERT_VALUES_EQUAL(lowerTxId, scanTxId);
    }

    Y_UNIT_TEST(ShouldJoinFirstWriteTxWhenLowerVersionArrivesAfterSchemaBarrierAndRestart) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto [first, second] = AttachTwoCompleteWorkers(env, info);
        const auto scanTxId = AssignWriteTx(env, info.ControllerId, 30000);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(second, MakeSchemaChange(31000)));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, {first, second});
        DescribeReplication(env, info);
        SendHeartbeat(env, info.ControllerId, first, TRowVersion(10000, 0));
        SendHeartbeat(env, info.ControllerId, second, TRowVersion(40000, 0));
        UNIT_ASSERT(WaitFor([&] {
            return ReadWorkerHeartbeatStep(env, info.ControllerId, first) == 10000u
                && ReadWorkerHeartbeatStep(env, info.ControllerId, second) == 40000u;
        }));

        // when
        const auto lowerTxId = AssignWriteTx(env, info.ControllerId, 15000);

        // then
        UNIT_ASSERT_VALUES_EQUAL(lowerTxId, scanTxId);
    }

    Y_UNIT_TEST_TWIN(ShouldShareWriteTxWithLaggingScanAfterSchemaBarrier, Restart) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto [first, second] = AttachTwoCompleteWorkers(env, info);
        const auto sharedTxId = AssignWriteTx(env, info.ControllerId, 5000);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(first, MakeSchemaChange(6000)));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        if (Restart) {
            RestartController(env, info.ControllerId);
            AttachWorkers(env, info.ControllerId, {first, second});
            DescribeReplication(env, info);
        }

        // when
        const auto laggingTxId = AssignWriteTx(env, info.ControllerId, 15000);

        // then
        UNIT_ASSERT_VALUES_EQUAL(laggingTxId, sharedTxId);
    }

    Y_UNIT_TEST_TWIN(ShouldOpenSeparateWriteTxWhenFirstCommitIsProposedBeforeHeartbeatResetAndRestart, IndexMetadata) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 2, "root@builtin", true);
        auto& runtime = env.GetRuntime();
        const auto [first, second] = AttachTwoCompleteWorkers(env, info);
        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TCommitWritesRecorder(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto proposedTxId = AssignWriteTx(env, info.ControllerId, 15000);
        SendHeartbeat(env, info.ControllerId, first, TRowVersion(20000, 0));
        SendHeartbeat(env, info.ControllerId, second, TRowVersion(20000, 0));
        runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        auto schema = MakeSchemaChange(21000, 10, 2, !IndexMetadata);
        if (IndexMetadata) {
            schema.MutableIndexes();
        }
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(first, schema));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        UNIT_ASSERT(ReadWorkerHeartbeatStep(env, info.ControllerId, second) == 0u);
        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, {first, second});
        DescribeReplication(env, info);

        // when
        const auto nextTxId = AssignWriteTx(env, info.ControllerId, 25000);

        // then
        UNIT_ASSERT_VALUES_UNEQUAL(nextTxId, proposedTxId);
        runtime.RegisterService(MakeTxProxyID(), txProxy);
    }

    Y_UNIT_TEST(ShouldOpenSeparateWriteTxWhenReplicationRowHasNoFirstCommitMark) {
        // given
        TEnv env;
        const auto info = StartReplication(env, 2, "root@builtin", true);
        const auto [first, second] = AttachTwoCompleteWorkers(env, info);
        const auto scanTxId = AssignWriteTx(env, info.ControllerId, 5000);
        NKikimrMiniKQL::TResult result;
        UNIT_ASSERT_VALUES_EQUAL(LocalQuery(env.GetRuntime(), info.ControllerId, Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications key '('('FirstCommitProposed (Null))))))
        ))", first.ReplicationId()), result), NKikimrProto::OK);
        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, {first, second});
        DescribeReplication(env, info);

        // when
        const auto laggingTxId = AssignWriteTx(env, info.ControllerId, 15000);

        // then
        UNIT_ASSERT_VALUES_UNEQUAL(laggingTxId, scanTxId);
    }
}

Y_UNIT_TEST_SUITE(IndexBuild) {
    using namespace NTestHelpers;

    void CheckSyncIndexJoinBoundaryAndScopedAssignmentsSurviveRestart(bool committedBase) {
        TIndexBuildTestEnv env;
        const auto& info = env.Info;
        const auto& base = env.Base;
        auto& runtime = env.GetRuntime();
        const auto global = env.Send<TEvService::TEvTxIdResult>(info.ControllerId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(committedBase ? 95000 : 50, 0)}));
        const auto globalId = global->Get()->Record.GetVersionTxIds(0).GetTxId();
        if (committedBase) {
            SendHeartbeat(env, info.ControllerId, base, TRowVersion(100000, 0));
            // Wait for the real commit and durable frontier, then restart
            // while the base is idle and every assignment has been erased.
            const bool committed = WaitFor([&] {
                NKikimrMiniKQL::TResult result;
                UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, info.ControllerId, R"((
                    (return (AsList (SetResult 'Frontier
                        (SelectRow 'Replications '('('Id (Uint64 '1))) '('CommittedStep)))))
                ))", result), NKikimrProto::OK);

                const auto& value = result.GetValue().GetStruct(0).GetOptional().GetOptional().GetStruct(0);
                return value.HasOptional() && value.GetOptional().GetUint64() == 100000;
            }, 100, TDuration::MilliSeconds(20));
            UNIT_ASSERT(committed);

            RestartController(env, info.ControllerId);
            AttachWorkers(env, info.ControllerId, {base});
        }

        const auto worker = env.StartIndexBuild();
        const auto request = [&](TRowVersion version) {
            auto event = MakeHolder<TEvService::TEvGetTxId>(TVector<TRowVersion>{version});
            worker.Serialize(*event->Record.MutableWorker());
            return env.Send<TEvService::TEvTxIdResult>(info.ControllerId, std::move(event));
        };

        env.ReportProgress(worker, 1, TRowVersion(200, 8));
        env.AssertBuildPhase(worker, NKikimrReplication::TIndexBuildState::FILLING);

        const auto local = request(TRowVersion(201, 0));
        const auto localId = local->Get()->Record.GetVersionTxIds(0).GetTxId();
        UNIT_ASSERT(localId != globalId);
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(local->Get()->Record.GetVersionTxIds(0).GetVersion()),
            TRowVersion(10000, 0));

        // Step equality is insufficient: Hjoin must be strictly above M,
        // including its TxId component.
        env.ReportProgress(worker, 2, TRowVersion(200, 9));
        env.AssertBuildPhase(worker, NKikimrReplication::TIndexBuildState::FILLING);

        env.ReportProgress(worker, 3, TRowVersion(200, 10));
        const auto before = ReadIndexBuild(env, info.ControllerId, worker);
        UNIT_ASSERT(before.GetPhase() == NKikimrReplication::TIndexBuildState::JOINING);

        const auto join = TRowVersion::FromProto(before.GetJoinVersion());
        UNIT_ASSERT(join > TRowVersion(committedBase ? 100000 : 10000, 0));

        const auto shared = request(join);
        const auto sharedId = shared->Get()->Record.GetVersionTxIds(0).GetTxId();
        UNIT_ASSERT(sharedId != localId);
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(shared->Get()->Record.GetVersionTxIds(0).GetBegin()), join);

        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, {base, worker});
        const auto after = ReadIndexBuild(env, info.ControllerId, worker);
        UNIT_ASSERT_VALUES_EQUAL(after.SerializeAsString(), before.SerializeAsString());

        const auto recoveredLocal = request(TRowVersion(201, 0));
        UNIT_ASSERT_VALUES_EQUAL(recoveredLocal->Get()->Record.GetVersionTxIds(0).GetTxId(), localId);

        const auto recoveredShared = request(join);
        UNIT_ASSERT_VALUES_EQUAL(recoveredShared->Get()->Record.GetVersionTxIds(0).GetTxId(), sharedId);
        env.AssertIndexWriteOnly();
    }

    Y_UNIT_TEST(SyncIndexJoinBoundaryAndScopedAssignmentsSurviveRestart) {
        CheckSyncIndexJoinBoundaryAndScopedAssignmentsSurviveRestart(false);
    }

    Y_UNIT_TEST(SyncIndexJoinBeyondCompletedGlobalFrontierAfterRestart) {
        CheckSyncIndexJoinBoundaryAndScopedAssignmentsSurviveRestart(true);
    }

    Y_UNIT_TEST(ShouldKeepIndexBuildStreamDirectWhenKeyRangeIsEnabled) {
        // given
        auto flags = MakeIndexReplicationFlags();
        flags.FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        TIndexBuildTestEnv env(flags);
        const auto readPartitioningMode = [&](const TString& tablePath) {
            const auto description = env.GetDescription(tablePath);
            const auto& streams = description.GetPathDescription().GetTable().GetCdcStreams();
            UNIT_ASSERT_VALUES_EQUAL_C(streams.size(), 1, description.DebugString());
            return streams.at(0).GetPartitioningMode();
        };

        // when
        env.StartIndexBuild();

        // then
        UNIT_ASSERT_VALUES_EQUAL(readPartitioningMode("/Root/table1"),
            NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange);
        UNIT_ASSERT_VALUES_EQUAL(readPartitioningMode("/Root/table1/by_value/indexImplTable"),
            NKikimrSchemeOp::ECdcStreamPartitioningModeDirect);
    }

    enum class ELegacyJoinEnd { Recover, Done, DropIndex };

    void CheckRowSyncIndexJoinFromOlderController(ELegacyJoinEnd end) {
        TIndexBuildTestEnv env(MakeIndexReplicationFlags(), false);
        const auto& info = env.Info;
        const auto worker = env.StartIndexBuild();
        CompleteSchemaChange(env, info.ControllerId, env.Base, MakeSyncIndexSchemaChange());
        WaitForAppliedSchemaBarrier(env, info.ControllerId, env.Base);
        env.AssertBuildPhase(worker, NKikimrReplication::TIndexBuildState::FILLING);

        // A controller that predates ROW index builds takes the GLOBAL path and persists a join
        // with its write tx and one opened after it.
        auto build = ReadIndexBuild(env, info.ControllerId, worker);
        build.SetPhase(NKikimrReplication::TIndexBuildState::JOINING);
        TRowVersion(300, 0).ToProto(build.MutableJoinVersion());
        WriteIndexBuild(env, info.ControllerId, worker, build);
        const auto txIdQuery = [](ui64 step) {
            return Sprintf(R"((
                (let key '('('VersionStep (Uint64 '%lu)) '('VersionTxId (Uint64 '0))))
                (return (AsList (SetResult 'Row (SelectRow 'TxIds key '('WriteTxId)))))
            ))", step);
        };
        const auto hasTxId = [&](ui64 step) {
            const auto result = ReadControllerQuery(env.GetRuntime(), info.ControllerId, txIdQuery(step));
            return result.GetValue().GetStruct(0).GetOptional().HasOptional();
        };
        for (const ui64 step : {300, 400}) {
            NKikimrMiniKQL::TResult result;
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(env.GetRuntime(), info.ControllerId, Sprintf(R"((
                (let key '('('VersionStep (Uint64 '%lu)) '('VersionTxId (Uint64 '0))))
                (let row '('('WriteTxId (Uint64 '%lu)) '('FromVersionStep (Uint64 '%lu)) '('FromVersionTxId (Uint64 '0))))
                (return (AsList (UpdateRow 'TxIds key row)))
            ))", step, 900000 + step, step), result), NKikimrProto::OK);
        }
        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, {env.Base, worker});
        env.AssertBuildPhase(worker, NKikimrReplication::TIndexBuildState::JOINING);
        env.AssertIndexWriteOnly();
        UNIT_ASSERT(hasTxId(300) && hasTxId(400));

        if (end == ELegacyJoinEnd::DropIndex) {
            const auto drop = env.Session.ExecuteSchemeQuery("ALTER TABLE `/Root/table1` DROP INDEX by_value;").GetValueSync();
            UNIT_ASSERT_C(drop.IsSuccess(), drop.GetIssues().ToString());
            auto schema = MakeSchemaChange(101, 11, 3, false);
            schema.MutableIndexes();
            env.SendAsync(info.ControllerId, MakeSchemaChangeReport(env.Base, schema));
            env.StopWorker(worker);
            env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            CompleteSchemaChange(env, info.ControllerId, env.Base, schema);
            UNIT_ASSERT(WaitFor([&] {
                return !env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize();
            }, 600));
            UNIT_ASSERT(WaitFor([&] { return !hasTxId(300) && !hasTxId(400); }, 600));
            RestartController(env, info.ControllerId);
            UNIT_ASSERT(!hasTxId(300) && !hasTxId(400));
            return;
        }

        if (end == ELegacyJoinEnd::Done) {
            env.AlterReplication(MakeDoneRequest(info, 1007));
            UNIT_ASSERT(WaitFor([&] {
                return ReadIndexBuild(env, info.ControllerId, worker).GetPhase() == NKikimrReplication::TIndexBuildState::CANCELLING;
            }, 600));
            UNIT_ASSERT(!hasTxId(300) && !hasTxId(400));
            RestartController(env, info.ControllerId);
            UNIT_ASSERT(!hasTxId(300) && !hasTxId(400));
            return;
        }

        env.ReportProgress(worker, 1, TRowVersion(200, 8));
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadIndexBuild(env, info.ControllerId, worker).GetPhase() == NKikimrReplication::TIndexBuildState::READY;
        }, 600), ReadIndexBuild(env, info.ControllerId, worker).DebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription()
            .GetTable().GetTableIndexes(0).GetState(), NKikimrSchemeOp::EIndexStateReady);
        UNIT_ASSERT(!ReadIndexBuild(env, info.ControllerId, worker).HasJoinVersion());
        UNIT_ASSERT(!hasTxId(300) && !hasTxId(400));

        RestartController(env, info.ControllerId);
        UNIT_ASSERT(!hasTxId(300) && !hasTxId(400));
    }

    Y_UNIT_TEST(RowSyncIndexRecoversJoinFromOlderController) {
        CheckRowSyncIndexJoinFromOlderController(ELegacyJoinEnd::Recover);
    }

    Y_UNIT_TEST(RowSyncIndexCancelsJoinFromOlderController) {
        CheckRowSyncIndexJoinFromOlderController(ELegacyJoinEnd::Done);
    }

    Y_UNIT_TEST(RowSyncIndexDropsJoinFromOlderControllerWithDroppedIndex) {
        CheckRowSyncIndexJoinFromOlderController(ELegacyJoinEnd::DropIndex);
    }

    Y_UNIT_TEST(RowSyncIndexFillSurvivesControllerRestart) {
        TIndexBuildTestEnv env(MakeIndexReplicationFlags(), false);
        const auto& info = env.Info;
        const auto worker = env.StartIndexBuild();
        CompleteSchemaChange(env, info.ControllerId, env.Base, MakeSyncIndexSchemaChange());
        WaitForAppliedSchemaBarrier(env, info.ControllerId, env.Base);
        env.AssertBuildPhase(worker, NKikimrReplication::TIndexBuildState::FILLING);
        env.AssertIndexWriteOnly();

        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, {env.Base, worker});
        env.AssertBuildPhase(worker, NKikimrReplication::TIndexBuildState::FILLING);
        env.AssertIndexWriteOnly();

        // ROW has no join: a heartbeat below the scanned maximum still ends the fill.
        env.ReportProgress(worker, 1, TRowVersion(200, 8));
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadIndexBuild(env, info.ControllerId, worker).GetPhase() == NKikimrReplication::TIndexBuildState::READY;
        }, 600), ReadIndexBuild(env, info.ControllerId, worker).DebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription()
            .GetTable().GetTableIndexes(0).GetState(), NKikimrSchemeOp::EIndexStateReady);
        UNIT_ASSERT(!ReadIndexBuild(env, info.ControllerId, worker).HasJoinVersion());
    }

    // A pre-upgrade service would take a ROW index heartbeat for a row and abort.
    Y_UNIT_TEST(RowIndexWorkerWaitsForHeartbeatSupport) {
        TIndexBuildTestEnv env(MakeIndexReplicationFlags(), false);
        const auto& info = env.Info;
        AttachWorkers(env, info.ControllerId, {env.Base}, false);
        env.AddSourceIndex();
        env.ReportSchemaChange();
        // A boot pass has held the worker back for the older service.
        UNIT_ASSERT(WaitFor([&] {
            NActorsProto::TRemoteHttpInfo request;
            request.SetMethod(HTTP_METHOD_GET);
            request.SetPath("/app");
            return env.Send<NMon::TEvRemoteHttpInfoRes>(info.ControllerId, new NMon::TEvRemoteHttpInfo(std::move(request)))
                ->Get()->Html.Contains("skipped: waiting for ROW index heartbeat support");
        }, 600));
        env.GetRuntime().Send(IEventHandle::New(env.GetSender(), env.GetSender(), NActors::NewEvent<TEvents::TEvWakeup>()));
        TAutoPtr<IEventHandle> handle;
        const auto [early, marker] = env.GetRuntime().GrabEdgeEvents<TEvService::TEvRunWorker, TEvents::TEvWakeup>(handle);
        UNIT_ASSERT_C(marker && !early, "index-build worker was assigned to a service without ROW index heartbeats");

        AttachWorkers(env, info.ControllerId, {env.Base});
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        UNIT_ASSERT_VALUES_UNEQUAL(worker.TargetId(), env.Base.TargetId());
        UNIT_ASSERT(run->Get()->Record.GetCommand().GetLocalTableWriter().GetIndexBuild());

        // An older service that reports it running gets it stopped.
        AttachWorkers(env, info.ControllerId, {env.Base, worker}, false);
        const auto stop = env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), worker);
    }

    Y_UNIT_TEST(ShouldReplyRequestedIntervalWhenScopedIndexWriteReusesLaterTxId) {
        // given
        TIndexBuildTestEnv env;
        const auto worker = env.StartIndexBuild();
        env.ReportProgress(worker, 1, TRowVersion(200, 8));
        const auto later = env.RequestTxId(worker, 55000);

        // when
        const auto earlier = env.RequestTxId(worker, 35000);

        // then
        const auto& assigned = earlier->Get()->Record.GetVersionTxIds(0);
        UNIT_ASSERT_VALUES_EQUAL(assigned.GetTxId(), later->Get()->Record.GetVersionTxIds(0).GetTxId());
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(assigned.GetBegin()), TRowVersion(30000, 0));
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(assigned.GetVersion()), TRowVersion(40000, 0));
    }

    Y_UNIT_TEST(ShouldReplyRequestedIntervalWhenJoinedIndexWriteReusesLaterTxId) {
        // given
        TIndexBuildTestEnv env;
        const auto worker = env.StartIndexBuild();
        env.ReportProgress(worker, 1, TRowVersion(200, 10));
        UNIT_ASSERT(WaitFor([&] {
            return ReadIndexBuild(env, env.Info.ControllerId, worker).GetPhase()
                == NKikimrReplication::TIndexBuildState::JOINING;
        }));
        const auto join = TRowVersion::FromProto(ReadIndexBuild(env, env.Info.ControllerId, worker).GetJoinVersion());
        const auto later = env.RequestTxId(worker, join.Step + 35000);

        // when
        const auto earlier = env.RequestTxId(worker, join.Step + 15000);

        // then
        const auto& assigned = earlier->Get()->Record.GetVersionTxIds(0);
        UNIT_ASSERT_VALUES_EQUAL(assigned.GetTxId(), later->Get()->Record.GetVersionTxIds(0).GetTxId());
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(assigned.GetBegin()), TRowVersion(join.Step + 10000, 0));
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(assigned.GetVersion()), TRowVersion(join.Step + 20000, 0));
    }

    enum class EIndexCancellationScenario {
        Normal,
        LateWorkerError,
        Interrupted,
    };

    struct TIndexCancellationSettings {
        bool Joining = false;
        bool Restart = false;
        bool Paused = false;
        EIndexCancellationScenario Scenario = EIndexCancellationScenario::Normal;
    };

    void CheckDoneWithUnfinishedSyncIndex(const TIndexCancellationSettings& settings) {
        TIndexBuildTestEnv env;
        const auto& info = env.Info;
        const auto& base = env.Base;
        auto& runtime = env.GetRuntime();
        const auto worker = env.StartIndexBuild();
        if (settings.Joining) {
            env.ReportProgress(worker, 1, TRowVersion(200, 10));
            env.AssertBuildPhase(worker, NKikimrReplication::TIndexBuildState::JOINING);
        }

        // Verification completes without an index-build heartbeat quorum.
        env.CompleteBarrier();
        env.AssertIndexWriteOnly();
        if (settings.Paused) {
            RequestPause(env, info, 1004);
            for (ui32 i = 0; i < 2; ++i) {
                const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
                SendWorkerStopped(env, info.ControllerId,
                    TWorkerId::Parse(stop->Get()->Record.GetWorker()));
            }

            WaitForPaused(env, info);
        }

        TActorId removalGate;
        if (settings.Scenario != EIndexCancellationScenario::Normal) {
            removalGate = InstallWorkerRemovalGate(env, info.ControllerId, worker);
        }

        auto request = MakeDoneRequest(info, 1005);

        env.SendAsync(info.ControllerId, std::move(request));
        const auto result = runtime.GrabEdgeEvent<TEvController::TEvAlterReplicationResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        if (!settings.Paused) {
            if (removalGate) {
                UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
                    TWorkerRemovalGate::Blocked);
            } else {
                const auto stopIndex = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
                UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stopIndex->Get()->Record.GetWorker()), worker);
            }

            UNIT_ASSERT(!DescribeReplication(env, info)->Get()->Record.GetState().HasDone());
            env.AssertBuildPhase(worker, NKikimrReplication::TIndexBuildState::CANCELLING);
            if (settings.Scenario == EIndexCancellationScenario::LateWorkerError) {
                env.SendAsync(info.ControllerId, new TEvService::TEvWorkerStatus(worker,
                    NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
                    NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "cancelled reader failed"));
                const auto state = DescribeReplication(env, info)->Get()->Record.GetState();
                UNIT_ASSERT_C(state.HasStandBy(), state.DebugString());
                // The error itself confirms worker shutdown. Keep removal
                // requests blocked until the base is allowed to detach.
            } else if (settings.Scenario == EIndexCancellationScenario::Interrupted) {
                // Emulate the durable state left by the old error handler.
                // Recovery must repair it after restart and an explicit DONE retry.
                NKikimrMiniKQL::TResult result;
                UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, info.ControllerId, Sprintf(R"((
                    (let targetKey '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
                    (let replicationKey '('('Id (Uint64 '%lu))))
                    (return (AsList
                        (UpdateRow 'Targets targetKey '('('DstState (Uint8 '255))))
                        (UpdateRow 'Replications replicationKey '('('State (Uint8 '255))))))
                ))", worker.ReplicationId(), worker.TargetId(), worker.ReplicationId()), result), NKikimrProto::OK);
            }

            if (settings.Restart) {
                RestartController(env, info.ControllerId);
                // The detached index worker can now be removed; the base must
                // remain in replica mode until cancellation is confirmed.
                AttachWorkers(env, info.ControllerId, {base});
                if (settings.Scenario == EIndexCancellationScenario::Interrupted) {
                    UNIT_ASSERT(DescribeReplication(env, info)->Get()->Record.GetState().HasError());

                    env.AlterReplication(MakeDoneRequest(info, 1006));
                }
            } else if (!removalGate) {
                SendWorkerStopped(env, info.ControllerId, worker);
            }

            const auto stopBase = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stopBase->Get()->Record.GetWorker()), base);
            UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription()
                .GetTable().TableIndexesSize(), 0);
            if (removalGate && !settings.Restart) {
                env.SendAsync(removalGate, NActors::NewEvent<TEvents::TEvWakeup>(TWorkerRemovalGate::Release));
            }

            SendWorkerStopped(env, info.ControllerId, base);
        }

        AssertEventuallyDone(env, info);
        AssertIndexCancellationCleanedUp(env);
    }

    Y_UNIT_TEST(DoneCancelsFillingSyncIndex) {
        CheckDoneWithUnfinishedSyncIndex({});
    }

    Y_UNIT_TEST(DoneCancelsJoiningSyncIndexAfterRestart) {
        CheckDoneWithUnfinishedSyncIndex({.Joining = true, .Restart = true});
    }

    Y_UNIT_TEST(DoneCancelsFillingSyncIndexFromPaused) {
        CheckDoneWithUnfinishedSyncIndex({.Paused = true});
    }

    Y_UNIT_TEST(DoneCancelsSyncIndexAfterLateWorkerError) {
        CheckDoneWithUnfinishedSyncIndex({.Scenario = EIndexCancellationScenario::LateWorkerError});
    }

    Y_UNIT_TEST(DoneCancelsSyncIndexAfterLateWorkerErrorAndRestart) {
        CheckDoneWithUnfinishedSyncIndex({.Restart = true, .Scenario = EIndexCancellationScenario::LateWorkerError});
    }

    Y_UNIT_TEST(DoneRetriesInterruptedSyncIndexCancellationAfterRestart) {
        CheckDoneWithUnfinishedSyncIndex({.Restart = true, .Scenario = EIndexCancellationScenario::Interrupted});
    }

    Y_UNIT_TEST(DropOwnsStreamRemovalAfterIndexCancellationRestart) {
        TIndexBuildTestEnv env;
        const auto& info = env.Info;
        auto& runtime = env.GetRuntime();
        const auto worker = env.StartIndexBuild();
        env.CompleteBarrier();
        // Keep the source reachable; this test completes real stream removal.
        auto done = MakeAlterReplicationRequest(info, 1010);
        done->Record.MutableSwitchState()->MutableDone()->SetFailoverMode(
            NKikimrReplication::TReplicationState::TDone::FAILOVER_MODE_FORCE);
        env.AlterReplication(std::move(done));
        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), worker);
        env.AssertBuildPhase(worker, NKikimrReplication::TIndexBuildState::CANCELLING);

        auto& limits = *runtime.GetAppData().ReplicationConfig.MutableSchemeOperationLimits();
        limits.SetInflightDropStreamLimit(0);
        const auto drop = [&] {
            auto request = MakeHolder<TEvController::TEvDropReplication>();
            info.PathId.ToProto(request->Record.MutablePathId());
            request->Record.MutableOperationId()->SetTxId(1011);
            request->Record.SetCascade(true);
            env.SendAsync(info.ControllerId, std::move(request));
        };
        drop();
        DescribeReplication(env, info);
        RestartController(env, info.ControllerId);
        drop();
        // Recovery removes unadopted workers before source cleanup can start.
        // Keep the limiter closed until those removals and another queued index
        // transaction complete, exposing an erroneous cancellation Shutdown.
        UNIT_ASSERT_C(
            WaitFor([&] {
                const auto result = ReadControllerQuery(
                    runtime,
                    info.ControllerId,
                    R"((
                (let range '('('ReplicationId (Uint64 '1) (Uint64 '1))
                    '('TargetId (Null) (Void)) '('WorkerId (Null) (Void))))
                (return (AsList (SetResult 'Rows (SelectRange 'Workers range '('WorkerId) '())))))
            )");
                return result.GetValue().GetStruct(0).GetOptional().GetStruct(0).ListSize() == 0;
            }),
            "DROP did not remove recovered workers");
        auto progress = MakeHolder<TEvService::TEvIndexBuildProgress>();
        worker.Serialize(*progress->Record.MutableWorker());
        env.SendAsync(info.ControllerId, std::move(progress));
        env.AssertBuildPhase(worker, NKikimrReplication::TIndexBuildState::CANCELLING);
        DescribeReplication(env, info);

        // Hold source DDL so one target's completion cannot restart a remover
        // incorrectly retired by cancellation of another target.
        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(
            MakeTxProxyID(),
            runtime.Register(
                new TDropCdcStreamRequestGate(txProxy, env.GetSender())));
        Y_DEFER {
            runtime.RegisterService(MakeTxProxyID(), txProxy);
        };
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        limits.SetInflightDropStreamLimit(2);
        env.SendAsync(info.ControllerId, NActors::NewEvent<TEvPrivate::TEvCancelDropStream>());
        const auto first = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender(), TDuration::Seconds(5));
        const auto second = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender(), TDuration::Seconds(5));
        UNIT_ASSERT_C(first && second, "Index cancellation retired a queued DROP stream remover");
        runtime.RegisterService(MakeTxProxyID(), txProxy);
        runtime.Send(first->Forward(txProxy));
        runtime.Send(second->Forward(txProxy));
        UNIT_ASSERT_C(
            WaitFor(
                [&] {
                    return DescribeReplication(env, info)->Get()->Record.GetStatus()
                        == NKikimrReplication::TEvDescribeReplicationResult::NOT_FOUND;
                },
                150),
            "Index cancellation retired DROP's stream remover after restart");
        const auto dropped = runtime.GrabEdgeEvent<TEvController::TEvDropReplicationResult>(env.GetSender());
        UNIT_ASSERT(dropped->Get()->Record.GetStatus() == NKikimrReplication::TEvDropReplicationResult::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/table1").GetPathDescription().GetTable().CdcStreamsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            env.GetDescription("/Root/replica1").GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
    }

    void CheckDoneWithCreatingIndexStream(bool restart) {
        TIndexBuildTestEnv env;
        const auto& info = env.Info;
        const auto& base = env.Base;
        auto& runtime = env.GetRuntime();

        env.AddSourceIndex();

        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(
            new TCreateCdcStreamRequestGate(txProxy, env.GetSender())));
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        env.ReportSchemaChange();
        const auto createStream = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(createStream->Get()->Record.GetTransaction().GetModifyScheme()
            .GetWorkingDir(), "/Root/table1/by_value");

        runtime.RegisterService(MakeTxProxyID(), txProxy);

        ui64 indexTargetId = 0;
        const auto description = DescribeReplication(env, info);
        for (const auto& target : description->Get()->Record.GetTargets()) {
            if (target.GetId() != base.TargetId()) {
                UNIT_ASSERT(!indexTargetId);
                indexTargetId = target.GetId();
            }
        }

        UNIT_ASSERT(indexTargetId);

        const TWorkerId indexWorker(base.ReplicationId(), indexTargetId, 0);
        env.AssertBuildPhase(indexWorker, NKikimrReplication::TIndexBuildState::FILLING);

        const auto readStream = [&] {
            NKikimrMiniKQL::TResult result;
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, info.ControllerId, Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
                (return (AsList (SetResult 'Stream (SelectRow 'SrcStreams key '('Name 'ConsumerName 'State)))))
            ))", base.ReplicationId(), indexTargetId), result), NKikimrProto::OK);
            return result.SerializeAsString();
        };
        const auto streamBefore = readStream();
        UNIT_ASSERT(streamBefore.Contains(createStream->Get()->Record.GetTransaction().GetModifyScheme()
            .GetCreateCdcStream().GetStreamDescription().GetName()));
        UNIT_ASSERT(streamBefore.Contains("replicationConsumer"));

        env.CompleteBarrier();

        // Make the source unavailable before requesting forced DONE.
        env.AlterReplication(MakeAlterReplicationRequest(info, 1004, true));

        const auto pipeService = MakePipePerNodeCacheID(false);
        const auto pipeCache = runtime.GetLocalServiceId(pipeService);
        const auto gate = runtime.Register(new TSchemaDescribeGate(pipeCache, env.GetSender(),
            env.GetPathId("/Root/replica1")));
        runtime.RegisterService(pipeService, gate);
        env.AlterReplication(MakeDoneRequest(info, 1005));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
            TSchemaDescribeGate::Blocked);
        env.AssertBuildPhase(indexWorker, NKikimrReplication::TIndexBuildState::CANCELLING);

        const auto checkLateResults = [&](bool done) {
            for (const auto status : {NYdb::EStatus::SUCCESS, NYdb::EStatus::SCHEME_ERROR}) {
                env.SendAsync(info.ControllerId, NActors::NewEvent<TEvPrivate::TEvCreateStreamResult>(
                    base.ReplicationId(), indexTargetId, NYdb::TStatus(status, NYdb::NIssue::TIssues())));
                const auto state = DescribeReplication(env, info)->Get()->Record.GetState();
                UNIT_ASSERT_C(done ? state.HasDone() : state.HasStandBy(), state.DebugString());
                UNIT_ASSERT_VALUES_EQUAL(readStream(), streamBefore);
            }
        };
        checkLateResults(false);
        if (restart) {
            RestartController(env, info.ControllerId);
            UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender())->Get()->Tag,
                TSchemaDescribeGate::Blocked);

            AttachWorkers(env, info.ControllerId, {base});
            checkLateResults(false);
        }

        runtime.RegisterService(pipeService, pipeCache);
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TSchemaDescribeGate::Release));
        env.StopWorker(base);
        AssertEventuallyDone(env, info);
        env.AssertBuildPhase(indexWorker, NKikimrReplication::TIndexBuildState::CANCELLED);
        checkLateResults(true);
        AssertIndexCancellationCleanedUp(env);
    }

    Y_UNIT_TEST(DoneCancelsSyncIndexWithCreatingStream) {
        CheckDoneWithCreatingIndexStream(false);
    }

    Y_UNIT_TEST(DoneCancelsSyncIndexWithCreatingStreamAfterRestart) {
        CheckDoneWithCreatingIndexStream(true);
    }

    struct TStartedWorkers {
        TWorkerId Altered;
        TWorkerId Building;
        TVector<TWorkerId> Indexes;
    };

    TStartedWorkers GrabStartedWorkers(TTestEnv& env) {
        TVector<NKikimrReplication::TEvRunWorker> runs;
        while (runs.size() < 4) {
            runs.push_back(env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender())->Get()->Record);
        }

        std::optional<TWorkerId> altered;
        std::optional<TWorkerId> building;
        TVector<TWorkerId> indexes;
        const auto replica1 = env.GetPathId("/Root/replica1");
        for (const auto& run : runs) {
            const auto& command = run.GetCommand();
            const auto worker = TWorkerId::Parse(run.GetWorker());
            if (command.GetRemoteTopicReader().GetRetryOnSchemeError()) {
                indexes.push_back(worker);
            } else if (TPathId::FromProto(command.GetLocalTableWriter().GetPathId()) == replica1) {
                altered = worker;
            } else {
                building = worker;
            }
        }

        UNIT_ASSERT(altered && building);
        UNIT_ASSERT_VALUES_EQUAL(indexes.size(), 2);
        return {*altered, *building, std::move(indexes)};
    }

    NKikimrReplication::TSchemaChange MakeTwoSyncIndexesSchemaChange() {
        auto schema = MakeSyncIndexSchemaChange();
        auto& index = *schema.MutableIndexes()->AddItems();
        index.SetName("by_value2");
        index.SetType("GlobalSync");
        index.AddIndexColumns("value");
        return schema;
    }

    struct TUnrelatedIndexJoinEnv: public TTestEnv {
        const TReplicationTestInfo Info;
        const TStartedWorkers Workers;
        NYdb::NTable::TTableClient Client;
        NYdb::NTable::TSession Session;
        const TWorkerId Stalled;
        const TRowVersion Join;

        TUnrelatedIndexJoinEnv()
            : TTestEnv(MakeIndexReplicationFlags())
            , Info(StartReplication(*this, 2, "root@builtin", true, true))
            , Workers(GrabStartedWorkers(*this))
            , Client(CreateTableClient(*this))
            , Session(CreateTableSession(*this, Client))
            , Stalled(StartStalledIndexJoin())
            , Join(TRowVersion::FromProto(ReadIndexBuild(*this, Info.ControllerId, Stalled).GetJoinVersion()))
        {
        }

        void SendHeartbeats(const TRowVersion& version) {
            for (const auto& worker : {Workers.Altered, Workers.Building, Workers.Indexes.at(0), Workers.Indexes.at(1)}) {
                SendHeartbeat(*this, Info.ControllerId, worker, version);
            }
        }

        TRowVersion AfterJoin() const {
            return TRowVersion(Join.Step + 10000, 0);
        }

        void StopWorkers(ui32 count) {
            for (ui32 stopped = 0; stopped < count; ++stopped) {
                const auto stop = GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(GetSender(), TDuration::Seconds(30));
                UNIT_ASSERT_C(stop, "Only " << stopped << " of " << count << " workers were stopped");
                SendWorkerStopped(*this, Info.ControllerId, TWorkerId::Parse(stop->Get()->Record.GetWorker()));
            }
        }

    private:
        TWorkerId StartStalledIndexJoin() {
            auto& runtime = GetRuntime();
            AttachWorkers(*this, Info.ControllerId,
                {Workers.Altered, Workers.Building, Workers.Indexes.at(0), Workers.Indexes.at(1)});
            AddSyncIndex(Session, "/Root/table2", "by_value2");
            const auto schema = MakeTwoSyncIndexesSchemaChange();
            SendAsync(Info.ControllerId, MakeSchemaChangeReport(Workers.Building, schema));
            runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(GetSender());
            const auto stalled = TWorkerId::Parse(runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(GetSender())
                ->Get()->Record.GetWorker());
            AttachWorkers(*this, Info.ControllerId,
                {Workers.Altered, Workers.Building, Workers.Indexes.at(0), Workers.Indexes.at(1), stalled});

            auto progress = MakeHolder<TEvService::TEvIndexBuildProgress>();
            stalled.Serialize(*progress->Record.MutableWorker());
            progress->Record.MutableProgress()->SetOffset(1);
            progress->Record.MutableProgress()->SetSwitchOffset(1);
            TRowVersion(200, 9).ToProto(progress->Record.MutableProgress()->MutableMaxVersion());
            TRowVersion(200, 10).ToProto(progress->Record.MutableProgress()->MutableHeartbeat());
            Send<TEvService::TEvIndexBuildProgressResult>(Info.ControllerId, std::move(progress));
            UNIT_ASSERT(ReadIndexBuild(*this, Info.ControllerId, stalled).GetPhase()
                == NKikimrReplication::TIndexBuildState::JOINING);

            CompleteSchemaChange(*this, Info.ControllerId, Workers.Building, schema);
            SendHeartbeats(TRowVersion(300, 0));
            WaitForAppliedSchemaBarrier(*this, Info.ControllerId, Workers.Building);
            return stalled;
        }

    public:
        void DropAlteredTableIndex() {
            auto& runtime = GetRuntime();
            const auto drop = Session.ExecuteSchemeQuery("ALTER TABLE `/Root/table1` DROP INDEX by_value;").GetValueSync();
            UNIT_ASSERT_C(drop.IsSuccess(), drop.GetIssues().ToString());

            auto schema = MakeSchemaChange(100, 10, 2, false);
            schema.MutableIndexes();
            SendAsync(Info.ControllerId, MakeSchemaChangeReport(Workers.Altered, schema));
            const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(GetSender());
            SendWorkerStopped(*this, Info.ControllerId, TWorkerId::Parse(stop->Get()->Record.GetWorker()));
            runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(GetSender());
            CompleteSchemaChange(*this, Info.ControllerId, Workers.Altered, schema);
        }

        void AddAlteredTableColumn() {
            const auto add = Session.ExecuteSchemeQuery("ALTER TABLE `/Root/table1` ADD COLUMN extra Uint64;").GetValueSync();
            UNIT_ASSERT_C(add.IsSuccess(), add.GetIssues().ToString());

            auto schema = MakeSyncIndexSchemaChange();
            auto& extra = *schema.AddColumns();
            extra.SetName("extra");
            extra.SetType("Uint64");
            SendAsync(Info.ControllerId, MakeSchemaChangeReport(Workers.Altered, schema));
            UNIT_ASSERT_C(GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(GetSender(), TDuration::Seconds(30)),
                "Column barrier did not release the altered table worker");
            CompleteSchemaChange(*this, Info.ControllerId, Workers.Altered, schema);
        }
    };

    Y_UNIT_TEST(ShouldApplyIndexOnlyBarrierWhenUnrelatedIndexJoinStalls) {
        // given
        TUnrelatedIndexJoinEnv env;
        env.DropAlteredTableIndex();

        // when
        env.SendHeartbeats(env.AfterJoin());

        // then
        WaitForAppliedSchemaBarrier(env, env.Info.ControllerId, env.Workers.Altered);
        UNIT_ASSERT(ReadIndexBuild(env, env.Info.ControllerId, env.Stalled).GetPhase()
            == NKikimrReplication::TIndexBuildState::JOINING);
    }

    Y_UNIT_TEST(ShouldPauseWhenUnrelatedIndexJoinStallsAfterIndexOnlyBarrier) {
        // given
        TUnrelatedIndexJoinEnv env;
        env.DropAlteredTableIndex();
        env.SendHeartbeats(env.AfterJoin());

        // when
        RequestPause(env, env.Info, 1101);

        // then
        env.StopWorkers(4);
        WaitForPaused(env, env.Info);
    }

    Y_UNIT_TEST(ShouldFinishDoneWhenUnrelatedIndexJoinStallsAfterIndexOnlyBarrier) {
        // given
        TUnrelatedIndexJoinEnv env;
        env.DropAlteredTableIndex();
        env.SendHeartbeats(env.AfterJoin());

        // when
        const auto result = env.Send<TEvController::TEvAlterReplicationResult>(env.Info.ControllerId,
            MakeDoneRequest(env.Info, 1102));

        // then
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        env.StopWorkers(4);
        AssertEventuallyDone(env, env.Info);
    }

    Y_UNIT_TEST(ShouldFinishDoneWhenColumnBarrierWaitsForStalledIndexJoin) {
        // given
        constexpr ui32 AppliedPhase = 3;
        constexpr ui32 VerifyingPhase = 5;
        TUnrelatedIndexJoinEnv env;
        env.AddAlteredTableColumn();
        UNIT_ASSERT_VALUES_EQUAL(ReadSchemaBarrierPhase(env, env.Info.ControllerId, env.Workers.Altered), VerifyingPhase);
        env.SendHeartbeats(env.AfterJoin());

        // when
        const auto result = env.Send<TEvController::TEvAlterReplicationResult>(env.Info.ControllerId,
            MakeDoneRequest(env.Info, 1103));

        // then
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadIndexBuild(env, env.Info.ControllerId, env.Stalled).GetPhase()
                == NKikimrReplication::TIndexBuildState::CANCELLING;
        }), "Forced DONE did not cancel the stalled index build");
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadSchemaBarrierPhase(env, env.Info.ControllerId, env.Workers.Altered) == AppliedPhase;
        }, 300), "Column barrier did not reach Applied");
        env.StopWorkers(5);
        AssertEventuallyDone(env, env.Info);
        UNIT_ASSERT(ReadIndexBuild(env, env.Info.ControllerId, env.Stalled).GetPhase()
            == NKikimrReplication::TIndexBuildState::CANCELLED);
    }

    Y_UNIT_TEST(ShouldCancelIndexBuildOnDoneWhenBaseBarrierIsVerifying) {
        // given
        constexpr ui32 VerifyingPhase = 5;
        TIndexBuildTestEnv env;
        auto& runtime = env.GetRuntime();
        const auto worker = env.StartIndexBuild();
        UNIT_ASSERT_VALUES_EQUAL(ReadSchemaBarrierPhase(env, env.Info.ControllerId, env.Base), VerifyingPhase);

        // when
        env.AlterReplication(MakeDoneRequest(env.Info, 1104));

        // then
        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT_C(stop, "DONE did not cancel the index build while its base barrier was verifying");
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), worker);
        SendWorkerStopped(env, env.Info.ControllerId, worker);
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadIndexBuild(env, env.Info.ControllerId, worker).GetPhase()
                == NKikimrReplication::TIndexBuildState::CANCELLED;
        }, 150), "Index build was not cancelled");
    }

    Y_UNIT_TEST(ShouldDeferIndexBuildCancellationOnDoneWhenBaseTableAlterIsPending) {
        // given
        constexpr ui32 AlteringPhase = 2;
        TIndexBuildTestEnv env;
        auto& runtime = env.GetRuntime();
        const auto worker = env.StartIndexBuild();
        env.CompleteBarrier();

        const auto pipeService = MakePipePerNodeCacheID(false);
        const auto pipeCache = runtime.GetLocalServiceId(pipeService);
        const auto gate = runtime.Register(new TSchemaDescribeGate(pipeCache, env.GetSender(),
            env.GetPathId("/Root/replica1")));
        runtime.RegisterService(pipeService, gate);
        auto schema = MakeSchemaChange(400, 20, 3);
        schema.MutableIndexes()->CopyFrom(MakeSyncIndexSchemaChange().GetIndexes());
        env.SendAsync(env.Info.ControllerId, MakeSchemaChangeReport(env.Base, schema));
        const auto blocked = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT_C(blocked, "Base table alter did not start");
        UNIT_ASSERT_VALUES_EQUAL(blocked->Get()->Tag, TSchemaDescribeGate::Blocked);
        UNIT_ASSERT_VALUES_EQUAL(ReadSchemaBarrierPhase(env, env.Info.ControllerId, env.Base), AlteringPhase);

        // when
        env.AlterReplication(MakeDoneRequest(env.Info, 1105));

        // then
        env.AssertBuildPhase(worker, NKikimrReplication::TIndexBuildState::FILLING);
        runtime.RegisterService(pipeService, pipeCache);
        env.SendAsync(gate, NActors::NewEvent<TEvents::TEvWakeup>(TSchemaDescribeGate::Release));
        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT_C(stop, "DONE did not cancel the index build after the base table alter");
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), worker);
        SendWorkerStopped(env, env.Info.ControllerId, worker);
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadIndexBuild(env, env.Info.ControllerId, worker).GetPhase()
                == NKikimrReplication::TIndexBuildState::CANCELLED;
        }, 150), "Index build was not cancelled");
    }

    Y_UNIT_TEST(ShouldAddColumnWhenSchemaReportListsIndexCancelledOnDone) {
        // given
        TIndexBuildTestEnv env;
        auto& runtime = env.GetRuntime();
        const auto worker = env.StartIndexBuild();
        env.AlterReplication(MakeDoneRequest(env.Info, 1106));
        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT_C(stop, "DONE did not cancel the index build");
        SendWorkerStopped(env, env.Info.ControllerId, worker);
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadIndexBuild(env, env.Info.ControllerId, worker).GetPhase()
                == NKikimrReplication::TIndexBuildState::CANCELLED;
        }, 150), "Index build was not cancelled");
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), 0);
        CompleteSchemaChange(env, env.Info.ControllerId, env.Base, MakeSyncIndexSchemaChange());
        auto schema = MakeSchemaChange(400, 20, 3);
        schema.MutableIndexes()->CopyFrom(MakeSyncIndexSchemaChange().GetIndexes());

        // when
        env.SendAsync(env.Info.ControllerId, MakeSchemaChangeReport(env.Base, schema));

        // then
        const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT_C(release, "Column barrier did not release the worker: "
            << DescribeReplication(env, env.Info)->Get()->Record.GetState().DebugString());
        WaitForColumnCount(env, "/Root/replica1", 3);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), 0);
        const auto state = DescribeReplication(env, env.Info)->Get()->Record.GetState();
        UNIT_ASSERT_C(!state.HasError(), state.DebugString());
    }

    NKikimrReplication::TSchemaChange MakeDropIndexSchemaChange() {
        auto schema = MakeSchemaChange(400, 20, 3, false);
        schema.MutableIndexes();
        return schema;
    }

    struct TIndexCancellationInFlightEnv: public TIndexBuildTestEnv {
        const TWorkerId Worker;
        const TActorId Gate;
        TEvents::TEvWakeup::TPtr Cancel;

        TIndexCancellationInFlightEnv()
            : Worker(StartIndexBuild())
            , Gate(GetRuntime().Register(new TIndexRemovalGate(
                GetRuntime().GetLocalServiceId(MakePipePerNodeCacheID(false)), GetSender())))
        {
            auto& runtime = GetRuntime();
            runtime.RegisterService(MakePipePerNodeCacheID(false), Gate);
            AlterReplication(MakeDoneRequest(Info, 1107));
            StopWorker(Worker);
            Cancel = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(GetSender(), TDuration::Seconds(30));
            UNIT_ASSERT_C(Cancel, "DONE did not propose the index build cancellation");
        }

        void ReportDropIndex() {
            SendAsync(Info.ControllerId, MakeSchemaChangeReport(Base, MakeDropIndexSchemaChange()));
        }

        void WaitForDeferredDropIndex() {
            UNIT_ASSERT_C(WaitFor([&] {
                return ReadWorkerHeartbeatStep(*this, Info.ControllerId, Base) == 400u;
            }), "Base table barrier did not defer the DROP INDEX report");
        }
    };

    Y_UNIT_TEST(ShouldDeferDropIndexWhenIndexBuildIsCancelling) {
        // given
        TIndexCancellationInFlightEnv env;
        CompleteSchemaChange(env, env.Info.ControllerId, env.Base, MakeSyncIndexSchemaChange());

        // when
        env.ReportDropIndex();

        // then
        env.WaitForDeferredDropIndex();
        UNIT_ASSERT_C(!GrabEdgeEventWithin<TEvents::TEvWakeup>(env, TDuration::Seconds(3)),
            "DROP INDEX was proposed before the cancellation result");
        env.AssertBuildPhase(env.Worker, NKikimrReplication::TIndexBuildState::CANCELLING);
    }

    Y_UNIT_TEST(ShouldStartColumnBarrierWhenIndexBuildIsCancelling) {
        // given
        TIndexCancellationInFlightEnv env;
        auto& runtime = env.GetRuntime();
        CompleteSchemaChange(env, env.Info.ControllerId, env.Base, MakeSyncIndexSchemaChange());
        auto schema = MakeSchemaChange(400, 20, 3);
        schema.MutableIndexes()->CopyFrom(MakeSyncIndexSchemaChange().GetIndexes());

        // when
        env.SendAsync(env.Info.ControllerId, MakeSchemaChangeReport(env.Base, schema));

        // then
        const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT_C(release, "A column change that keeps the index waited for the index build cancellation");
        WaitForColumnCount(env, "/Root/replica1", 3);
        const auto state = DescribeReplication(env, env.Info)->Get()->Record.GetState();
        UNIT_ASSERT_C(!state.HasError(), state.DebugString());
        env.AssertBuildPhase(env.Worker, NKikimrReplication::TIndexBuildState::CANCELLING);
    }

    Y_UNIT_TEST(ShouldNotCancelIndexBuildOnDoneWhenDropIndexIsInFlight) {
        // given
        TIndexBuildTestEnv env;
        auto& runtime = env.GetRuntime();
        const auto worker = env.StartIndexBuild();
        CompleteSchemaChange(env, env.Info.ControllerId, env.Base, MakeSyncIndexSchemaChange());
        const auto pipeService = MakePipePerNodeCacheID(false);
        const auto gate = runtime.Register(new TIndexRemovalGate(runtime.GetLocalServiceId(pipeService), env.GetSender()));
        runtime.RegisterService(pipeService, gate);
        env.SendAsync(env.Info.ControllerId, MakeSchemaChangeReport(env.Base, MakeDropIndexSchemaChange()));
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender(), TDuration::Seconds(30)),
            "DROP INDEX was not proposed");

        // when
        env.AlterReplication(MakeDoneRequest(env.Info, 1109));

        // then
        UNIT_ASSERT_C(!GrabEdgeEventWithin<TEvents::TEvWakeup>(env, TDuration::Seconds(3)),
            "DONE proposed the index build cancellation while DROP INDEX was in flight");
        UNIT_ASSERT(ReadIndexBuild(env, env.Info.ControllerId, worker).GetPhase()
            != NKikimrReplication::TIndexBuildState::CANCELLING);
    }

    Y_UNIT_TEST(ShouldFinishDoneWhenCancellationRemovesIndexBeforeDropIndex) {
        // given
        TIndexCancellationInFlightEnv env;
        auto& runtime = env.GetRuntime();
        const auto controller = InstallControllerGate(env, env.Info.ControllerId, [](THolder<IActor> actor, TActorId) {
            return new TDeferredAlterResumeGate(std::move(actor));
        });
        CompleteSchemaChange(env, env.Info.ControllerId, env.Base, MakeSyncIndexSchemaChange());
        env.ReportDropIndex();
        env.WaitForDeferredDropIndex();
        env.SendAsync(env.Gate, NActors::NewEvent<TEvents::TEvWakeup>(env.Cancel->Get()->Tag));
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadIndexBuild(env, env.Info.ControllerId, env.Worker).GetPhase()
                == NKikimrReplication::TIndexBuildState::CANCELLED;
        }, 150), "Index build was not cancelled");
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().TableIndexesSize(), 0);

        // when
        env.ReportDropIndex();

        // then
        const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT_C(release, "DROP INDEX barrier did not release the worker: "
            << DescribeReplication(env, env.Info)->Get()->Record.GetState().DebugString());
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(release->Get()->Record.GetWorker()), env.Base);
        CompleteSchemaChange(env, env.Info.ControllerId, env.Base, MakeDropIndexSchemaChange());
        SendHeartbeat(env, env.Info.ControllerId, env.Base, TRowVersion(500, 0));
        env.SendAsync(controller, NActors::NewEvent<TEvents::TEvWakeup>(TDeferredAlterResumeGate::Release));
        env.StopWorker(env.Base);
        AssertEventuallyDone(env, env.Info);
    }

    Y_UNIT_TEST(ShouldWaitForDeferredColumnReportWithoutIndexMetadataBeforeDone) {
        // given
        TIndexCancellationInFlightEnv env;
        auto& runtime = env.GetRuntime();
        CompleteSchemaChange(env, env.Info.ControllerId, env.Base, MakeSyncIndexSchemaChange());
        const auto schema = MakeSchemaChange(400, 20, 3);
        env.SendAsync(env.Info.ControllerId, MakeSchemaChangeReport(env.Base, schema));
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadWorkerHeartbeatStep(env, env.Info.ControllerId, env.Base) == 400u;
        }), "Base table barrier did not defer the column report without index metadata");

        // when
        env.SendAsync(env.Gate, NActors::NewEvent<TEvents::TEvWakeup>(env.Cancel->Get()->Tag));

        // then
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadIndexBuild(env, env.Info.ControllerId, env.Worker).GetPhase()
                == NKikimrReplication::TIndexBuildState::CANCELLED;
        }, 150), "Index build was not cancelled");
        UNIT_ASSERT_C(!GrabEdgeEventWithin<TEvService::TEvStopWorker>(env, TDuration::Seconds(3)),
            "DONE stopped the worker before its deferred column report");
        env.SendAsync(env.Info.ControllerId, MakeSchemaChangeReport(env.Base, schema));
        const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT_C(release, "Deferred column report was not applied: "
            << DescribeReplication(env, env.Info)->Get()->Record.GetState().DebugString());
        WaitForColumnCount(env, "/Root/replica1", 3);
        CompleteSchemaChange(env, env.Info.ControllerId, env.Base, schema);
        SendHeartbeat(env, env.Info.ControllerId, env.Base, TRowVersion(500, 0));
        env.StopWorker(env.Base);
        AssertEventuallyDone(env, env.Info);
    }

    Y_UNIT_TEST(ShouldWarnAboutIndexRemovedByCancellation) {
        // given
        TIndexCancellationInFlightEnv env;

        // when
        env.SendAsync(env.Gate, NActors::NewEvent<TEvents::TEvWakeup>(env.Cancel->Get()->Tag));

        // then
        UNIT_ASSERT_C(WaitFor([&] {
            return ReadIndexBuild(env, env.Info.ControllerId, env.Worker).GetPhase()
                == NKikimrReplication::TIndexBuildState::CANCELLED;
        }, 150), "Index build was not cancelled");
        const auto description = DescribeReplication(env, env.Info);
        const auto& targets = description->Get()->Record.GetTargets();
        const auto base = FindIf(targets, [&](const auto& target) {
            return target.GetId() == env.Base.TargetId();
        });
        UNIT_ASSERT(base != targets.end());
        UNIT_ASSERT_C(AnyOf(base->GetIssues(), [](const auto& issue) {
            return issue.message() == "Source index was left out of the destination: by_value";
        }), base->ShortDebugString());
    }

    Y_UNIT_TEST(ShouldStopIndexBuildCancellationWhenDropRemovesIndexTarget) {
        // given
        TIndexCancellationInFlightEnv env;
        auto& runtime = env.GetRuntime();
        auto drop = MakeHolder<TEvController::TEvDropReplication>();
        env.Info.PathId.ToProto(drop->Record.MutablePathId());
        drop->Record.MutableOperationId()->SetTxId(1108);
        drop->Record.SetCascade(false);
        drop->Record.SetSourceCleanup(NKikimrReplication::SOURCE_CLEANUP_POLICY_ABANDON);

        // when
        env.SendAsync(env.Info.ControllerId, std::move(drop));

        // then
        env.StopWorker(env.Base);
        const auto dropped = runtime.GrabEdgeEvent<TEvController::TEvDropReplicationResult>(env.GetSender(),
            TDuration::Seconds(30));
        UNIT_ASSERT_C(dropped, "DROP did not remove the replication");
        UNIT_ASSERT(dropped->Get()->Record.GetStatus() == NKikimrReplication::TEvDropReplicationResult::SUCCESS);
        runtime.Send(new IEventHandle(env.Cancel->Sender, env.GetSender(), new TEvents::TEvPoison(),
            IEventHandle::FlagTrackDelivery));
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvents::TEvUndelivered>(env.GetSender(), TDuration::Seconds(30)),
            "Index build cancellation outlived its removed target");
    }

    void CheckSourceAddSyncIndex(bool globalConsistency) {
        TEnv env(MakeIndexReplicationFlags());
        const auto info = StartReplication(env, 1, "root@builtin", globalConsistency, false,
            NKikimrSchemeOp::EIndexTypeGlobal, false);
        NYdb::NTable::TTableClient client(env.GetDriver(), NYdb::NTable::TClientSettings()
            .DiscoveryEndpoint(env.GetEndpoint())
            .Database(env.GetDatabase()));
        auto session = client.CreateSession().GetValueSync().GetSession();
        const auto execute = [&](const TString& query) {
            std::optional<NYdb::NTable::TDataQueryResult> result;
            const auto status = client.RetryOperationSync([&](NYdb::NTable::TSession retrySession) {
                result.emplace(retrySession.ExecuteDataQuery(query,
                    NYdb::NTable::TTxControl::BeginTx()
                        .CommitTx()).GetValueSync());
                return NYdb::TStatus(*result);
            });
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
            return std::move(*result);
        };
        // Until the checks during the fill are done, the index cannot leave write-only.
        const auto progressGate = InstallControllerGate(env, info.ControllerId, [](THolder<IActor> actor, TActorId) {
            return new TIndexBuildProgressGate(std::move(actor));
        });
        execute("UPSERT INTO `/Root/table1` (key, value) VALUES (1, 'old'), (2, 'deleted');");
        // The index must be added after the changefeed exists, so that it arrives as a schema change.
        UNIT_ASSERT(WaitFor([&] {
            const auto rows = session.ExecuteDataQuery("SELECT key FROM `/Root/replica1`;",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            return rows.IsSuccess() && rows.GetResultSet(0).RowsCount() == 2;
        }, 600));
        AddSyncIndex(session, "/Root/table1", "by_value");
        execute("UPSERT INTO `/Root/table1` (key, value) VALUES (1, 'new'), (3, 'inserted');");
        execute("DELETE FROM `/Root/table1` WHERE key = 2;");

        const auto assertCompactionPolicy = [&] {
            auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeScheme>(
                "/Root/replica1/by_value/indexImplTable");
            request->Record.MutableOptions()->SetShowPrivateTable(true);
            const auto response = env.Send<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>(
                env.GetSchemeshardId("/Root/replica1"), std::move(request));
            const auto& record = response->Get()->GetRecord();
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrScheme::StatusSuccess);

            const auto& config = record.GetPathDescription().GetTable().GetPartitionConfig();
            UNIT_ASSERT(config.HasCompactionPolicy());
            UNIT_ASSERT(!config.GetCompactionPolicy().GetKeepEraseMarkers());
        };
        bool restartedDuringBuild = false;
        const bool ready = WaitFor([&] {
            const auto description = env.GetDescription("/Root/replica1");
            const auto& table = description.GetPathDescription().GetTable();
            const auto* index = table.TableIndexesSize() == 1 ? &table.GetTableIndexes(0) : nullptr;
            const bool filling = index && index->GetState() == NKikimrSchemeOp::EIndexStateWriteOnly;
            if (!restartedDuringBuild && filling) {
                assertCompactionPolicy();
                const auto unfilled = session.ExecuteDataQuery(
                    "SELECT key FROM `/Root/replica1` VIEW by_value;",
                    NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_C(!unfilled.IsSuccess(), "Index is readable before it is filled");
                execute("UPSERT INTO `/Root/table1` (key, value) VALUES (5, 'during-fill');");
                env.SendAsync(progressGate, NActors::NewEvent<TEvents::TEvWakeup>(TIndexBuildProgressGate::Release));
                env.SendAsync(info.ControllerId, new TEvents::TEvPoisonPill());
                InvalidateTabletResolverCache(env.GetRuntime(), info.ControllerId);
                restartedDuringBuild = true;
            }

            if (index && index->GetState() == NKikimrSchemeOp::EIndexStateReady) {
                return true;
            }

            if (!restartedDuringBuild) {
                const auto replication = DescribeReplication(env, info);
                UNIT_ASSERT_C(!replication->Get()->Record.GetState().HasError(), replication->Get()->Record.DebugString());
            }

            return false;
        }, 1200);
        UNIT_ASSERT_C(ready, "Timed out waiting for replicated ADD SYNC INDEX");
        UNIT_ASSERT(restartedDuringBuild);
        assertCompactionPolicy();

        InvalidateTabletResolverCache(env.GetRuntime(), info.ControllerId);
        const auto replication = DescribeReplication(env, info);
        UNIT_ASSERT_C(!replication->Get()->Record.GetState().HasError(), replication->Get()->Record.DebugString());

        const auto readIndex = [&] {
            const auto result = execute("SELECT key, value FROM `/Root/replica1` VIEW by_value ORDER BY key;");
            TVector<std::pair<ui32, TString>> rows;
            NYdb::TResultSetParser parser(result.GetResultSet(0));
            while (parser.TryNextRow()) {
                rows.emplace_back(parser.ColumnParser("key").GetOptionalUint32().value(),
                    TString(parser.ColumnParser("value").GetOptionalUtf8().value()));
            }
            return rows;
        };
        using TRows = TVector<std::pair<ui32, TString>>;
        const TRows original = {{1, "new"}, {3, "inserted"}};
        if (globalConsistency) {
            // GLOBAL joins at a commit point: the first read after Ready has every row written before the fill.
            auto first = readIndex();
            if (first.size() == 3 && first.back() == std::make_pair(5u, TString("during-fill"))) {
                first.pop_back();
            }
            UNIT_ASSERT_C(first == original, "first read after Ready has " << first.size() << " original rows");
        }
        // The write during the fill, and ROW, may lag behind Ready.
        TRows rows;
        const TRows expected = {{1, "new"}, {3, "inserted"}, {5, "during-fill"}};
        UNIT_ASSERT_C(WaitFor([&] {
            rows = readIndex();
            return rows == expected;
        }, 600), rows.size());

        // A controller restart must retain global membership after Ready.
        env.SendAsync(info.ControllerId, new TEvents::TEvPoisonPill());
        execute("UPSERT INTO `/Root/table1` (key, value) VALUES (4, 'after-restart');");
        UNIT_ASSERT_C(WaitFor([&] {
            const auto result = execute("SELECT key FROM `/Root/replica1` VIEW by_value WHERE value = 'after-restart';");
            return result.GetResultSet(0).RowsCount() == 1;
        }, 600), "Index did not resume after controller restart");
    }

    Y_UNIT_TEST(SourceAddSyncIndexWithGlobalConsistency) {
        CheckSourceAddSyncIndex(true);
    }

    Y_UNIT_TEST(SourceAddSyncIndexWithRowConsistency) {
        CheckSourceAddSyncIndex(false);
    }

    Y_UNIT_TEST(SourceAddSyncIndexWithRowConsistencyNeedsFlag) {
        auto flags = MakeIndexReplicationFlags();
        flags.FeatureFlags.SetEnableAsyncReplicationRowSyncIndex(false);
        TEnv env(flags);
        const auto info = StartReplication(env, 1, "root@builtin", false, false,
            NKikimrSchemeOp::EIndexTypeGlobal, false);
        NYdb::NTable::TTableClient client(env.GetDriver(), NYdb::NTable::TClientSettings()
            .DiscoveryEndpoint(env.GetEndpoint())
            .Database(env.GetDatabase()));
        auto session = client.CreateSession().GetValueSync().GetSession();
        // The index must be added after the changefeed exists, so that it arrives as a schema change.
        UNIT_ASSERT(WaitFor([&] {
            session.ExecuteDataQuery("UPSERT INTO `/Root/table1` (key, value) VALUES (1, 'one');",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            const auto rows = session.ExecuteDataQuery("SELECT key FROM `/Root/replica1`;",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            return rows.IsSuccess() && rows.GetResultSet(0).RowsCount() == 1;
        }, 600));
        AddSyncIndex(session, "/Root/table1", "by_value");

        TString issue;
        UNIT_ASSERT_C(WaitFor([&] {
            const auto replication = DescribeReplication(env, info);
            const auto& state = replication->Get()->Record.GetState();
            issue = state.DebugString();
            return state.HasError();
        }, 600), "Replication did not fail after ADD SYNC INDEX: " << issue);
        UNIT_ASSERT_STRING_CONTAINS(issue, "ADD SYNC INDEX replication requires global consistency");
        const auto description = env.GetDescription("/Root/replica1");
        UNIT_ASSERT_VALUES_EQUAL(description.GetPathDescription().GetTable().TableIndexesSize(), 0);
    }

    Y_UNIT_TEST(SourceAddUniqueIndexWithRowConsistencyFails) {
        TEnv env(MakeIndexReplicationFlags());
        const auto info = StartReplication(env, 1, "root@builtin", false, false,
            NKikimrSchemeOp::EIndexTypeGlobal, false);
        NYdb::NTable::TTableClient client(env.GetDriver(), NYdb::NTable::TClientSettings()
            .DiscoveryEndpoint(env.GetEndpoint())
            .Database(env.GetDatabase()));
        auto session = client.CreateSession().GetValueSync().GetSession();
        // The index must be added after the changefeed exists, so that it arrives as a schema change.
        UNIT_ASSERT(WaitFor([&] {
            session.ExecuteDataQuery("UPSERT INTO `/Root/table1` (key, value) VALUES (1, 'one');",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            const auto rows = session.ExecuteDataQuery("SELECT key FROM `/Root/replica1`;",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            return rows.IsSuccess() && rows.GetResultSet(0).RowsCount() == 1;
        }, 600));
        const auto result = session.ExecuteSchemeQuery(
            "ALTER TABLE `/Root/table1` ADD INDEX by_value GLOBAL UNIQUE SYNC ON (value);").GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        TString issue;
        UNIT_ASSERT_C(WaitFor([&] {
            const auto replication = DescribeReplication(env, info);
            const auto& state = replication->Get()->Record.GetState();
            issue = state.DebugString();
            return state.HasError();
        }, 600), "Replication did not fail after ADD UNIQUE INDEX: " << issue);
        UNIT_ASSERT_STRING_CONTAINS(issue, "ADD INDEX replication is not supported");
        const auto description = env.GetDescription("/Root/replica1");
        UNIT_ASSERT_VALUES_EQUAL(description.GetPathDescription().GetTable().TableIndexesSize(), 0);
    }

}

Y_UNIT_TEST_SUITE(DestinationCleanup) {
    Y_UNIT_TEST_TWIN(DropReadonlyTableWithCdcAfterDropReplication, GlobalConsistency) {
        TTestEnv env;
        CreateSourceTable(env, "replica1");
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        const auto cdc = session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/replica1` ADD CHANGEFEED restored_cdc
            WITH (FORMAT = "JSON", MODE = "UPDATES");
        )").GetValueSync();
        UNIT_ASSERT_C(cdc.IsSuccess(), cdc.GetIssues().ToString());

        // Model the metadata of an imported destination that retains a CDC stream.
        const ui64 schemeShardId = env.GetSchemeshardId("/Root/replica1");
        const ui64 txId = 100499;
        auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShardId);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        tx.SetInternal(true);
        env.GetPathId("/Root/replica1").ToProto(tx.MutableAlterTable()->MutablePathId());
        auto& config = *tx.MutableAlterTable()->MutableReplicationConfig();
        config.SetMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        config.SetConsistencyLevel(GlobalConsistency
            ? NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_GLOBAL
            : NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_ROW);
        config.SetImportState(NKikimrSchemeOp::TTableReplicationConfig::WAITING_IMPORT);
        const auto prepared = env.Send<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(
            schemeShardId, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL_C(prepared->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            prepared->Get()->Record.GetReason());
        env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(schemeShardId,
            new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(txId));

        const auto info = StartReplication(
            env, 1, "root@builtin", GlobalConsistency, false,
            NKikimrSchemeOp::EIndexTypeGlobal, false, false);
        WaitForPaused(env, info);
        UNIT_ASSERT_C(WaitFor([&] {
            return SourceStreamsReady(env, info, 1);
        }), "Source stream setup did not finish before resuming replication");
        const auto description = DescribeReplication(env, info);
        CompleteDestinationImport(env, info, description->Get()->Record.GetTargets(0).GetId());

        const auto resumed = session.ExecuteSchemeQuery(R"(
            ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = "STANDBY");
        )").GetValueSync();
        UNIT_ASSERT_C(resumed.IsSuccess(), resumed.GetIssues().ToString());
        const auto write = session.ExecuteDataQuery(
            "UPSERT INTO `/Root/table1` (key, value) VALUES (1, 'delivered');",
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        UNIT_ASSERT_C(WaitFor([&] {
            const auto state = DescribeReplication(env, info)->Get()->Record.GetState();
            UNIT_ASSERT_C(!state.HasError(), state.DebugString());
            const auto read = session.ExecuteDataQuery(
                "SELECT key FROM `/Root/replica1` WHERE key = 1 AND value = 'delivered';",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            if (read.GetStatus() == NYdb::EStatus::SCHEME_ERROR || read.GetStatus() == NYdb::EStatus::ABORTED) {
                return false;
            }
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            return read.GetResultSet(0).RowsCount() == 1;
        }, 300), "Replication did not deliver the row to the destination with CDC");
        const auto destinationId = env.GetPathId("/Root/replica1");

        // KIKIMR-27737: ordinary DROP leaves the destination as a readonly replica.
        const auto dropReplication = session.ExecuteSchemeQuery(
            "DROP ASYNC REPLICATION `/Root/replication`;").GetValueSync();
        UNIT_ASSERT_C(dropReplication.IsSuccess(), dropReplication.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replication").GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/replica1"), destinationId);
        AssertDestinationMode(env, "/Root/replica1",
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        const auto destination = env.GetDescription("/Root/replica1");
        UNIT_ASSERT_C(AnyOf(destination.GetPathDescription().GetUserAttributes(), [](const auto& attribute) {
            return attribute.GetKey() == "__async_replica" && attribute.GetValue() == "true";
        }), destination.DebugString());
        for (const auto* path : {"/Root/replica1/restored_cdc", "/Root/replica1/restored_cdc/streamImpl"}) {
            UNIT_ASSERT_VALUES_EQUAL_C(env.GetDescription(path).GetSchemeStatus(),
                NKikimrScheme::StatusSuccess, path);
        }

        // The standalone CDC operation still rejects a readonly replica.
        const auto dropCdc = session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/replica1` DROP CHANGEFEED restored_cdc;
        )").GetValueSync();
        UNIT_ASSERT(!dropCdc.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(dropCdc.GetIssues().ToString(), "path is an async replica table");

        // Exercise the user's SQL path, without InternalTransaction or CASCADE.
        const auto dropTable = session.ExecuteSchemeQuery("DROP TABLE `/Root/replica1`;").GetValueSync();
        UNIT_ASSERT_C(dropTable.IsSuccess(), dropTable.GetIssues().ToString());
        for (const auto* path : {"/Root/replica1", "/Root/replica1/restored_cdc", "/Root/replica1/restored_cdc/streamImpl"}) {
            const auto dropped = env.GetDescription(path);
            UNIT_ASSERT_VALUES_EQUAL_C(dropped.GetSchemeStatus(), NKikimrScheme::StatusPathDoesNotExist,
                path << ": " << dropped.DebugString());
        }
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/table1").GetSchemeStatus(), NKikimrScheme::StatusSuccess);
    }

}

Y_UNIT_TEST_SUITE(SchemaSyncDeferredAlter) {
    TReplicationTestInfo StartSchemaSyncReplication(TTestEnv& env) {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(1);
        UNIT_ASSERT_VALUES_EQUAL(env.RunCall([&] { return env.MkDir("/Root", "src"); }), NMsgBusProxy::MSTATUS_OK);
        env.CreateTable("/Root/src", *NTestHelpers::MakeTableDescription(NTestHelpers::TTestTableDescription{
            .Name = "t",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
            .ReplicationConfig = Nothing(),
        }));

        const auto service = runtime.Register(NTestHelpers::CreateReplicationMockService(env.GetSender()));
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), service);

        const ui64 schemeShard = env.GetPathId("/Root").OwnerId;
        const ui64 txId = 281474976715000;
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShard);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateReplication);
        tx.SetWorkingDir("/Root");
        auto& desc = *tx.MutableReplication();
        desc.SetName("replication");
        auto& config = *desc.MutableConfig();
        auto& params = *config.MutableSrcConnectionParams();
        params.SetEndpoint(env.GetEndpoint());
        params.SetDatabase("/Root");
        params.MutableOAuthToken()->SetToken("root@builtin");
        config.MutableConsistencySettings()->MutableRow();
        auto& target = *config.MutableSpecific()->AddTargets();
        target.SetSrcPath("/Root/src");
        target.SetDstPath("/Root/dst");
        config.MutableSchemaSync()->SetEnabled(true);

        const auto edge = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, schemeShard, edge, request.Release());
        auto result = runtime.GrabEdgeEvent<TEvSchemeShard::TEvModifySchemeTransactionResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            result->Get()->Record.ShortDebugString());
        ForwardToTablet(runtime, schemeShard, edge, new TEvSchemeShard::TEvNotifyTxCompletion(txId));
        runtime.GrabEdgeEvent<TEvSchemeShard::TEvNotifyTxCompletionResult>(edge);

        const auto replication = env.GetDescription("/Root/replication").GetPathDescription().GetReplicationDescription();
        UNIT_ASSERT(replication.GetConfig().GetSchemaSync().GetEnabled());
        TReplicationTestInfo info;
        info.ControllerId = replication.GetControllerId();
        info.PathId = env.GetPathId("/Root/replication");
        info.Config.CopyFrom(replication.GetConfig());
        const auto handshake = runtime.GrabEdgeEvent<TEvService::TEvHandshake>(env.GetSender());
        info.Generation = handshake->Get()->Record.GetController().GetGeneration();
        env.SendAsync(info.ControllerId, new TEvService::TEvStatus());
        return info;
    }

    // A config-only connection change while a state alter is deferred must not stall rounds.
    Y_UNIT_TEST(ConnectionChangeDuringDeferredAlterKeepsRounds) {
        NTestHelpers::TFeatureFlags flags;
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaSync(true);
        TTestEnv env(flags, true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartSchemaSyncReplication(env);

        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        const auto schema = MakeSchemaChange();
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema));
        runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, schema, true));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender())->Get()->Record.GetApplied());

        bool hold = true;
        TAutoPtr<IEventHandle> held;
        ui64 heldRound = 0;
        ui32 laterRounds = 0;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (!ev->HasEvent()) {
                return;
            }
            const auto* result = dynamic_cast<TEvPrivate::TEvSchemaRoundResult*>(ev->GetBase());
            if (!result) {
                return;
            }
            if (hold) {
                hold = false;
                heldRound = result->RoundId;
                held = std::move(ev);
            } else if (heldRound && result->RoundId > heldRound) {
                ++laterRounds;
            }
        });
        runtime.WaitFor("schema round result", [&] { return bool(held); }, TDuration::Seconds(60));

        auto resume = MakeAlterReplicationRequest(info, 150);
        resume->Record.MutableSwitchState()->MutableStandBy();
        auto resumed = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(resume));
        UNIT_ASSERT_VALUES_EQUAL(resumed->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        auto update = MakeAlterReplicationRequest(info, 151);
        update->Record.MutableConfig()->MutableSrcConnectionParams()->MutableOAuthToken()->SetToken("user@builtin");
        auto updated = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(update));
        UNIT_ASSERT_VALUES_EQUAL(updated->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);

        runtime.Send(held.Release());
        TDispatchOptions options;
        options.CustomFinalCondition = [&] { return laterRounds > 0; };
        options.FinalEvents.emplace_back([](IEventHandle&) { return false; });
        runtime.DispatchEvents(options, TDuration::Seconds(30));
        UNIT_ASSERT_C(laterRounds > 0, "no schema round after the stale result");
    }
}

} // NKikimr::NReplication::NController
