#include "schema_sync.h"
#include "schema_sync_ut_env.h"

#include <ydb/core/base/path.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/executor_pool_base.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/sdk/cpp/src/library/persqueue/topic_parser_public/topic_parser.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>

#include <atomic>

namespace NKikimr::NReplication::NController {

namespace {

const TString CreateT1 = "CREATE TABLE `/Root/src/t1` (key Uint32, value Utf8, PRIMARY KEY (key));";
const TString CreateDir = "CREATE TABLE `/Root/src/d/t2` (key Uint32, value Utf8, PRIMARY KEY (key));";

THashSet<TString> TargetDstPaths(const NKikimrReplication::TEvDescribeReplicationResult& desc) {
    THashSet<TString> paths;
    for (const auto& target : desc.GetTargets()) {
        paths.insert(target.GetDstPath());
    }
    return paths;
}

bool StoredSchemaSync(TSchemaSyncEnv& env) {
    return env.Destination.GetDescription(TSchemaSyncEnv::ReplicationPath)
        .GetPathDescription().GetReplicationDescription().GetConfig().GetSchemaSync().GetEnabled();
}

void AlterSourceEndpoint(TSchemaSyncEnv& env) {
    NKikimrSchemeOp::TReplicationDescription source;
    source.MutableConfig()->MutableSrcConnectionParams()->SetEndpoint(TSchemaSyncEnv::UnreachableEndpoint);
    UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(source), NKikimrScheme::StatusAccepted);
    const auto config = env.Destination.GetDescription(TSchemaSyncEnv::ReplicationPath)
        .GetPathDescription().GetReplicationDescription().GetConfig();
    UNIT_ASSERT_VALUES_EQUAL(config.GetSrcConnectionParams().GetEndpoint(), TSchemaSyncEnv::UnreachableEndpoint);
}

// Edits only the controller's copy of the config.
void SetControllerSchemaSync(TSchemaSyncEnv& env, bool enabled, ui64 rid = 0, bool followTopics = false) {
    rid = rid ? rid : env.GetReplicationId();
    const auto row = env.LocalQuery(Sprintf(R"((
        (let key '('('Id (Uint64 '%lu))))
        (return (AsList (SetResult 'R (SelectRow 'Replications key '('Config)))))
    ))", rid)).GetValue().GetStruct(0).GetOptional().GetOptional();
    NKikimrReplication::TReplicationConfig config;
    UNIT_ASSERT(config.ParseFromString(row.GetStruct(0).GetOptional().GetBytes()));
    UNIT_ASSERT_VALUES_EQUAL(config.GetSchemaSync().GetEnabled(), !enabled);
    config.MutableSchemaSync()->SetEnabled(enabled);
    if (followTopics) {
        config.MutableSchemaSync()->SetFollowTopics(true);
    }
    TStringBuilder escaped;
    for (const unsigned char c : config.SerializeAsString()) {
        escaped << Sprintf("\\x%02x", c);
    }
    env.LocalQuery(Sprintf(R"((
        (let key '('('Id (Uint64 '%lu))))
        (return (AsList (UpdateRow 'Replications key '('('Config (String '"%s"))))))
    ))", rid, escaped.c_str()));
}


// A controller without the catalog makes the targets: unmarked destinations, no catalog rows.
TSchemaSyncEnv::TFeatureFlags LegacyFlags() {
    auto flags = TSchemaSyncEnv::DefaultFlags();
    flags.FeatureFlags.SetEnableAsyncReplicationSchemaSync(false);
    flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(false);
    flags.FeatureFlags.SetEnableAsyncIndexReplication(false);
    return flags;
}

TSchemaSyncEnv::TFeatureFlags LegacyTopicFlags() {
    auto flags = TSchemaSyncEnv::TopicFlags();
    flags.FeatureFlags.SetEnableAsyncReplicationSchemaSync(false);
    flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(false);
    return flags;
}

const TString SrcTopic = "/Root/src/topic";
const TString DstTopic = "/Root/dst/topic";

std::optional<ui64> DstEndOffset(TSchemaSyncEnv& env, ui32 partition = 0) {
    const auto desc = env.DescribeTopic(env.Destination, DstTopic);
    if (!desc || desc->GetPartitions().size() <= partition || !desc->GetPartitions()[partition].GetPartitionStats()) {
        return std::nullopt;
    }
    return desc->GetPartitions()[partition].GetPartitionStats()->GetEndOffset();
}

size_t DstPartitions(TSchemaSyncEnv& env) {
    const auto desc = env.DescribeTopic(env.Destination, DstTopic);
    return desc ? desc->GetPartitions().size() : 0;
}

size_t SrcPartitions(TSchemaSyncEnv& env) {
    const auto desc = env.DescribeTopic(env.Source, SrcTopic);
    return desc ? desc->GetPartitions().size() : 0;
}

void SplitSrcPartition(TSchemaSyncEnv& env, ui32 partition) {
    env.AlterTopic(env.Source, SrcTopic, NYdb::NTopic::TAlterTopicSettings()
        .BeginAlterPartitioningSettings()
            .MaxActivePartitions(4)
            .BeginAlterAutoPartitioningSettings()
                .Strategy(NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp)
            .EndAlterAutoPartitioningSettings()
        .EndAlterTopicPartitioningSettings());
    const ui64 balancer = env.Source.GetDescription(SrcTopic).GetPathDescription().GetPersQueueGroup().GetBalancerTabletID();
    env.Source.GetRuntime().SendToPipe(balancer, env.Source.GetSender(),
        new TEvPQ::TEvPartitionScaleStatusChanged(partition, NKikimrPQ::EScaleStatus::NEED_SPLIT));
    env.WaitFor([&] { return SrcPartitions(env) > 1; }, "source partition split");
}

bool HasTargetIssue(const NKikimrReplication::TEvDescribeReplicationResult& desc, const TString& srcPath, TStringBuf reason) {
    for (const auto& target : desc.GetTargets()) {
        if (target.GetSrcPath() == srcPath) {
            for (const auto& issue : target.GetIssues()) {
                if (TStringBuf(issue.message()).Contains(reason)) {
                    return true;
                }
            }
        }
    }
    return false;
}

bool IsNotReplicated(const NKikimrReplication::TEvDescribeReplicationResult& desc, const TString& srcPath) {
    return AnyOf(desc.GetSchemaSync().GetNotReplicatedObjects(), [&](const auto& entry) { return entry.GetSrcPath() == srcPath; });
}

THashSet<ui64> TargetIds(const NKikimrReplication::TEvDescribeReplicationResult& desc) {
    THashSet<ui64> ids;
    for (const auto& target : desc.GetTargets()) {
        ids.insert(target.GetId());
    }
    return ids;
}

bool DstExists(TSchemaSyncEnv& env, const TString& path) {
    return env.Destination.GetDescription(path).GetSchemeStatus() == NKikimrScheme::StatusSuccess;
}

bool HasOwnerMark(TSchemaSyncEnv& env, const TString& path) {
    return env.Destination.GetDescription(path).GetPathDescription().GetTable().GetReplicationConfig().HasOwnerPathId();
}

// Lists each topic consumer by its public name with no _ydb_replication_consumer marker, as a federated source may.
class TUnmarkTopicConsumers: public TDecorator {
public:
    using TDecorator::TDecorator;

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext&) override {
        if (ev->GetTypeRewrite() == TEvPrivate::TEvSchemaRoundResult::EventType) {
            for (auto& seen : ev->Get<TEvPrivate::TEvSchemaRoundResult>()->Objects) {
                if (seen.Kind == TReplication::ETargetKind::Topic) {
                    for (auto& consumer : seen.Streams) {
                        consumer = NPersQueue::ConvertOldConsumerName(NPersQueue::ConvertNewConsumerName(consumer));
                    }
                    seen.ReplicationConsumer.clear();
                }
            }
        }
        return true;
    }
};

class TDecoratorInstaller: public TActorRunnableItem::TImpl<TDecoratorInstaller> {
public:
    explicit TDecoratorInstaller(THolder<IActor> installer)
        : Installer(std::move(installer))
    {}

    void DoRun(IActor* controller) noexcept {
        const std::unique_ptr<TDecoratorInstaller> self(this);
        if (controller) {
            TActivationContext::RegisterWithSameMailbox(Installer.Release(), controller->SelfId());
        }
    }

private:
    THolder<IActor> Installer;
};

// Swaps the decorator in on the controller's mailbox: observers miss its self-sent events on real threads.
template <typename TDecoratorType>
void DecorateController(TSchemaSyncEnv& env) {
    auto& runtime = env.Destination.GetRuntime();
    const auto controller = ResolveTablet(runtime, env.ControllerId);
    const auto installed = runtime.AllocateEdgeActor();
    THolder<IActor> installer(new TFunctorActor([controller] {
        auto& mailbox = TActivationContext::AsActorContext().Mailbox;
        THolder<IActor> decorator(new TDecoratorType(THolder<IActor>(mailbox.DetachActor(controller.LocalId()))));
        DoActorInit(TActivationContext::ActorSystem(), decorator.Get(), controller, {});
        mailbox.AttachActor(controller.LocalId(), decorator.Release());
    }, installed));
    auto request = MakeHolder<TEvents::TEvResumeRunnable>(nullptr);
    request->Item = new TDecoratorInstaller(std::move(installer));
    runtime.Send(new IEventHandle(controller, installed, request.Release(), TEvents::TEvResumeRunnable::EventFlags));
    UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(installed, TDuration::Seconds(30)));
}

// Holds the table navigates of one path (the poller's destination describe) while closed;
// fails the first ones while the fail count lasts.
class TSchemeCacheGate: public TActor<TSchemeCacheGate> {
public:
    static constexpr ui64 ReleaseTag = 0x5c4e;

    TSchemeCacheGate(const TActorId& cache, const TString& path, std::shared_ptr<std::atomic<bool>> closed,
            std::shared_ptr<std::atomic<ui32>> held, std::shared_ptr<std::atomic<ui32>> fail = {})
        : TActor(&TThis::StateWork)
        , Cache(cache)
        , Path(path)
        , Closed(std::move(closed))
        , HeldCount(std::move(held))
        , FailCount(fail ? std::move(fail) : std::make_shared<std::atomic<ui32>>(0))
    {
    }

    STATEFN(StateWork) {
        if (ev->GetTypeRewrite() == TEvents::TSystem::Wakeup && ev->Get<TEvents::TEvWakeup>()->Tag == ReleaseTag) {
            for (auto& event : Held) {
                TActivationContext::Forward(event, Cache);
            }
            Held.clear();
            return;
        }
        if (ev->GetTypeRewrite() == TEvTxProxySchemeCache::EvNavigateKeySet) {
            auto& request = ev->Get<TEvTxProxySchemeCache::TEvNavigateKeySet>()->Request;
            const bool matches = AnyOf(request->ResultSet, [&](const auto& entry) {
                return entry.Operation == NSchemeCache::TSchemeCacheNavigate::OpTable
                    && CanonizePath(entry.Path) == Path;
            });
            if (matches && FailCount->load() > 0) {
                --*FailCount;
                for (auto& entry : request->ResultSet) {
                    entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError;
                }
                Send(ev->Sender, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(request.Release()));
                return;
            }
            if (matches && Closed->load()) {
                Held.push_back(ev);
                ++*HeldCount;
                return;
            }
        }
        TActivationContext::Forward(ev, Cache);
    }

private:
    const TActorId Cache;
    const TString Path;
    std::shared_ptr<std::atomic<bool>> Closed;
    std::shared_ptr<std::atomic<ui32>> HeldCount;
    std::shared_ptr<std::atomic<ui32>> FailCount;
    TVector<TAutoPtr<IEventHandle>> Held;
};

struct TGate {
    TActorId Id;
    std::shared_ptr<std::atomic<bool>> Closed = std::make_shared<std::atomic<bool>>(false);
    std::shared_ptr<std::atomic<ui32>> Held = std::make_shared<std::atomic<ui32>>(0);
    std::shared_ptr<std::atomic<ui32>> Fail = std::make_shared<std::atomic<ui32>>(0);

    void Open(TSchemaSyncEnv& env) {
        Closed->store(false);
        env.Destination.GetRuntime().Send(new IEventHandle(Id, env.Destination.GetSender(),
            new TEvents::TEvWakeup(TSchemeCacheGate::ReleaseTag)));
    }
};

// Gates the poller's describe of a legacy destination.
TGate GateDestinationDescribe(TSchemaSyncEnv& env, const TString& path) {
    TGate gate;
    auto& runtime = env.Destination.GetRuntime();
    gate.Id = runtime.Register(new TSchemeCacheGate(runtime.GetLocalServiceId(MakeSchemeCacheID()), path,
        gate.Closed, gate.Held, gate.Fail));
    runtime.RegisterService(MakeSchemeCacheID(), gate.Id);
    return gate;
}

// Fails the source's table describes of one path with an unresolved path while closed, as a lagging scheme cache.
class TSourceDescribeGate: public TActor<TSourceDescribeGate> {
public:
    TSourceDescribeGate(const TActorId& cache, const TString& path, std::shared_ptr<std::atomic<bool>> closed,
            std::shared_ptr<std::atomic<ui32>> failed)
        : TActor(&TThis::StateWork)
        , Cache(cache)
        , Path(path)
        , Closed(std::move(closed))
        , Failed(std::move(failed))
    {
    }

    STATEFN(StateWork) {
        if (ev->GetTypeRewrite() == TEvTxProxySchemeCache::EvNavigateKeySet && Closed->load()) {
            auto& request = ev->Get<TEvTxProxySchemeCache::TEvNavigateKeySet>()->Request;
            if (request->ResultSet.size() == 1 && request->ResultSet[0].Operation == NSchemeCache::TSchemeCacheNavigate::OpList
                && CanonizePath(request->ResultSet[0].Path) == Path)
            {
                ++*Failed;
                request->ResultSet[0].Status = NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown;
                request->ErrorCount = 1;
                Send(ev->Sender, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(request.Release()));
                return;
            }
        }
        TActivationContext::Forward(ev, Cache);
    }

private:
    const TActorId Cache;
    const TString Path;
    std::shared_ptr<std::atomic<bool>> Closed;
    std::shared_ptr<std::atomic<ui32>> Failed;
};

std::optional<TString> HeldError(TSchemaSyncEnv& env, ui64 tid) {
    const auto rid = env.GetReplicationId();
    const auto row = env.LocalQuery(Sprintf(R"((
        (let t '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
        (return (AsList (SetResult 'R (SelectRow 'Targets t '('HeldError)))))
    ))", rid, tid)).GetValue().GetStruct(0).GetOptional().GetOptional().GetStruct(0).GetOptional();
    if (!row.HasText()) {
        return std::nullopt;
    }
    return row.GetText();
}

// Pauses the legacy replication; then resumes it in the controller's tables with schema sync on, for the next boot.
// An ALTER would restore the SchemeShard config without schema sync.
template <typename TChange>
void UpgradeWhilePaused(TSchemaSyncEnv& env, ui64 tid, TChange&& change, const TString& extra = {}) {
    NKikimrSchemeOp::TReplicationDescription state;
    state.MutableState()->MutablePaused();
    UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(state), NKikimrScheme::StatusAccepted);
    env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
    change();
    const auto rid = env.GetReplicationId();
    env.LocalQuery(Sprintf(R"((
        (let r '('('Id (Uint64 '%lu))))
        (let t '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
        (let s '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
        (return (AsList
            (UpdateRow 'Replications r '('('State (Uint8 '%u)) '('DesiredState (Uint8 '%u))))
            (UpdateRow 'Targets t '('('DstState (Uint8 '%u))))
            %s))
    ))", rid, rid, tid, rid, tid, static_cast<ui32>(TReplication::EState::Ready),
        static_cast<ui32>(TReplication::EState::Ready), static_cast<ui32>(TReplication::EDstState::Alter), extra.c_str()));
    SetControllerSchemaSync(env, true);
}

// The upgrade: the catalog starts on the next controller boot.
void StartCatalog(TSchemaSyncEnv& env, bool followTopics = false) {
    SetControllerSchemaSync(env, true, 0, followTopics);
    env.RebootController();
    env.WaitRound();
    env.WaitRound();
}
TString TargetsByPath(const NKikimrReplication::TEvDescribeReplicationResult& desc) {
    TMap<TString, ui64> ids;
    for (const auto& target : desc.GetTargets()) {
        ids[target.GetDstPath()] = target.GetId();
    }
    TStringBuilder out;
    for (const auto& [path, id] : ids) {
        out << path << '=' << id << ' ';
    }
    return out;
}

TString Escaped(const TString& value) {
    TStringBuilder escaped;
    for (const unsigned char c : value) {
        escaped << Sprintf("\\x%02x", c);
    }
    return escaped;
}

// Points the controller's stored config at another endpoint, as a DNS flip would; takes effect after a reboot.
void SetStoredEndpoint(TSchemaSyncEnv& env, const TString& endpoint) {
    const auto rid = env.GetReplicationId();
    const auto row = env.LocalQuery(Sprintf(R"((
        (let key '('('Id (Uint64 '%lu))))
        (return (AsList (SetResult 'R (SelectRow 'Replications key '('Config)))))
    ))", rid)).GetValue().GetStruct(0).GetOptional().GetOptional();
    NKikimrReplication::TReplicationConfig config;
    UNIT_ASSERT(config.ParseFromString(row.GetStruct(0).GetOptional().GetBytes()));
    config.MutableSrcConnectionParams()->SetEndpoint(endpoint);
    env.LocalQuery(Sprintf(R"((
        (let key '('('Id (Uint64 '%lu))))
        (return (AsList (UpdateRow 'Replications key '('('Config (String '"%s"))))))
    ))", rid, Escaped(config.SerializeAsString()).c_str()));
}

TString StoredDatabaseIdentity(TSchemaSyncEnv& env) {
    const auto row = env.LocalQuery(Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu))))
        (return (AsList (SetResult 'R (SelectRow 'SchemaSync key '('SourceDatabaseIdentity)))))
    ))", env.GetReplicationId())).GetValue().GetStruct(0).GetOptional().GetOptional();
    return TString(row.GetStruct(0).GetOptional().GetText());
}

TString StoredRootIdentities(TSchemaSyncEnv& env) {
    const auto row = env.LocalQuery(Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu))))
        (return (AsList (SetResult 'R (SelectRow 'SchemaSync key '('SourceRootIdentities)))))
    ))", env.GetReplicationId())).GetValue().GetStruct(0).GetOptional().GetOptional();
    return TString(row.GetStruct(0).GetOptional().GetText());
}

void SetStoredDatabaseIdentity(TSchemaSyncEnv& env, const TString& identity) {
    env.LocalQuery(Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu))))
        (return (AsList (UpdateRow 'SchemaSync key '('('SourceDatabaseIdentity (Utf8 '"%s"))))))
    ))", env.GetReplicationId(), identity.c_str()));
}

void ClearStoredRootIdentities(TSchemaSyncEnv& env) {
    env.LocalQuery(Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu))))
        (return (AsList (UpdateRow 'SchemaSync key '('('SourceRootIdentities (Utf8 '""))))))
    ))", env.GetReplicationId()));
}

void UpdateStoredObject(TSchemaSyncEnv& env, const TString& srcPath, const TString& columns) {
    const auto rid = env.GetReplicationId();
    const auto rows = env.LocalQuery(Sprintf(R"((
        (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
        (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Id 'SrcPath) '()))))
    ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
    for (size_t i = 0; i < rows.ListSize(); ++i) {
        const auto& row = rows.GetList(i); // members by name: Id, SrcPath
        if (row.GetStruct(1).GetOptional().GetText() != srcPath) {
            continue;
        }
        env.LocalQuery(Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'SchemaObjects key '(%s))))
        ))", rid, row.GetStruct(0).GetOptional().GetUint64(), columns.c_str()));
        return;
    }
    UNIT_FAIL("no schema object " << srcPath);
}

void SetStoredObjectKind(TSchemaSyncEnv& env, const TString& srcPath, TReplication::ETargetKind kind) {
    UpdateStoredObject(env, srcPath, Sprintf("'('Kind (Uint8 '%u))", static_cast<ui32>(kind)));
}

// Rounds before the reboot persist the identity they hold: reboot until the controller loads none.
void RebootWithoutDatabaseIdentity(TSchemaSyncEnv& env, TStringBuf issue, bool roots = false) {
    for (int attempt = 0; attempt < 10; ++attempt) {
        SetStoredDatabaseIdentity(env, "");
        if (roots) {
            ClearStoredRootIdentities(env); // as a catalog from before identities were stored
        }
        env.RebootController();
        bool loaded = false;
        env.WaitFor([&] {
            loaded = !StoredDatabaseIdentity(env).empty() || (roots && !StoredRootIdentities(env).empty());
            return loaded || env.Describe().GetSchemaSync().GetRoundIssue().Contains(issue);
        }, issue);
        if (!loaded) {
            return;
        }
    }
    UNIT_FAIL("the controller kept loading a database identity");
}

const TString OwnRow = "INSERT INTO `/Root/src/t1` (key, value) VALUES (1, 'own');";
const TString OwnRowYson = R"([[[1u];["own"]]])";

// Failed rounds keep every object, target and destination table; the round issue says why.
void AssertReplicaKept(TSchemaSyncEnv& env, const TString& ids, TStringBuf issue) {
    env.WaitFor([&] { return env.Describe().GetSchemaSync().GetRoundIssue().Contains(issue); }, issue);
    for (int i = 0; i < 5; ++i) {
        Sleep(TDuration::Seconds(1)); // failed rounds repeat every second
        const auto desc = env.Describe();
        UNIT_ASSERT_STRING_CONTAINS_C(desc.GetSchemaSync().GetRoundIssue(), issue, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 2, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString()); // all active
        UNIT_ASSERT_VALUES_EQUAL_C(TargetsByPath(desc), ids, desc.ShortDebugString());
    }
    UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/t1"), OwnRowYson);
}

enum class EGate {
    LaterStep, // DescribeTopic disagrees with the listing, as another database would
    LaterStepOrDenied, // every other DescribeTopic fails with SCHEME_ERROR: each round's last retry is an error
    Denied, // every DescribeTopic fails with SCHEME_ERROR
};

// Serves navigates of one path as the shared mode says.
class TCreationStepGate: public TActor<TCreationStepGate> {
public:
    TCreationStepGate(const TActorId& schemeCache, const TString& path, std::shared_ptr<std::atomic<EGate>> mode)
        : TActor(&TThis::StateWork)
        , SchemeCache(schemeCache)
        , Path(path)
        , Mode(std::move(mode))
    {
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySet, Handle);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            default:
                TActivationContext::Forward(ev, SchemeCache);
        }
    }

private:
    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& ev) {
        const auto& entries = ev->Get()->Request->ResultSet;
        if (entries.size() != 1 || CanonizePath(JoinPath(entries.front().Path)) != Path) {
            Send(ev->Forward(SchemeCache));
            return;
        }
        const ui64 id = ++LastId;
        Requesters.emplace(id, std::make_pair(ev->Sender, ev->Cookie));
        Send(SchemeCache, ev->Release().Release(), 0, id);
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto it = Requesters.find(ev->Cookie);
        UNIT_ASSERT(it != Requesters.end());
        const auto [sender, cookie] = it->second;
        Requesters.erase(it);
        auto result = ev->Release();
        const auto mode = Mode->load();
        for (auto& entry : result->Request->ResultSet) {
            const bool describe = entry.Operation == NSchemeCache::TSchemeCacheNavigate::OpList;
            if (describe && (mode == EGate::Denied || (mode == EGate::LaterStepOrDenied && ++Described % 2 == 0))) {
                entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::AccessDenied;
            } else if (entry.Self) {
                auto self = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TDirEntryInfo>(*entry.Self);
                self->Info.SetCreateStep(self->Info.GetCreateStep() + 1);
                entry.Self = self;
            }
        }
        Send(sender, result.Release(), 0, cookie);
    }

    const TActorId SchemeCache;
    const TString Path;
    const std::shared_ptr<std::atomic<EGate>> Mode;
    ui64 Described = 0;
    ui64 LastId = 0;
    THashMap<ui64, std::pair<TActorId, ui64>> Requesters;
};

// Shifts the creation step in describes of one path through the tx proxy, as DescribeTable on another database would.
class TDescribeStepGate: public TActor<TDescribeStepGate> {
public:
    TDescribeStepGate(const TActorId& txProxy, const TString& path)
        : TActor(&TThis::StateWork)
        , TxProxy(txProxy)
        , Path(path)
    {
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvNavigate, Handle);
            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            default:
                TActivationContext::Forward(ev, TxProxy);
        }
    }

private:
    void Handle(TEvTxUserProxy::TEvNavigate::TPtr& ev) {
        if (CanonizePath(ev->Get()->Record.GetDescribePath().GetPath()) != Path) {
            Send(ev->Forward(TxProxy));
            return;
        }
        const ui64 id = ++LastId;
        Requesters.emplace(id, std::make_pair(ev->Sender, ev->Cookie));
        Send(TxProxy, ev->Release().Release(), 0, id);
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto it = Requesters.find(ev->Cookie);
        UNIT_ASSERT(it != Requesters.end());
        const auto [sender, cookie] = it->second;
        Requesters.erase(it);
        auto* self = ev->Get()->MutableRecord()->MutablePathDescription()->MutableSelf();
        if (self->GetCreateStep()) {
            self->SetCreateStep(self->GetCreateStep() + 1);
        }
        Send(sender, ev->Release().Release(), 0, cookie);
    }

    const TActorId TxProxy;
    const TString Path;
    ui64 LastId = 0;
    THashMap<ui64, std::pair<TActorId, ui64>> Requesters;
};

void AssertRecovered(TSchemaSyncEnv& env, const TString& ids) {
    env.RebootController();
    env.WaitFor([&] { return !env.WaitRound().GetSchemaSync().HasRoundIssue(); }, "a clean round");
    const auto desc = env.Describe();
    UNIT_ASSERT_VALUES_EQUAL_C(TargetsByPath(desc), ids, desc.ShortDebugString());
    UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/t1"), OwnRowYson);
}

}

Y_UNIT_TEST_SUITE(SchemaSyncRounds) {
    Y_UNIT_TEST(InitialRoundIsTheDiscovery) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1, CreateDir});

        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetSchemaSync().GetInitialRoundDone();
        }, "initial round");

        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().ObjectsSize(), 0); // all active
        const auto paths = TargetDstPaths(desc);
        UNIT_ASSERT_C(paths.contains("/Root/dst/t1") && paths.contains("/Root/dst/d/t2"), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 2);

        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/d/t2") == "[]"; }, "destination table");
    }

    Y_UNIT_TEST(EmptyScopeStartsAndStaysEmptyAfterReboot) {
        TSchemaSyncEnv env;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 0);

        env.RebootController();
        env.WaitRound();
        const auto desc = env.Describe();
        UNIT_ASSERT(desc.GetSchemaSync().GetInitialRoundDone());
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 0);
    }

    Y_UNIT_TEST(RoundsKeepTargetsStableAcrossReboot) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1; }, "initial target");

        // A discoverer started beside the catalog after a reboot would add a second target (H8).
        env.RebootController();
        env.WaitRound();
        env.WaitRound();
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 1);
    }

    Y_UNIT_TEST(UnfinishedOrOtherKindsAreNotObjects) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {
            CreateT1,
            "CREATE TOPIC `/Root/src/topic`;",
        });
        const auto desc = env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 1);
        bool topicReported = false;
        for (const auto& entry : desc.GetSchemaSync().GetNotReplicatedObjects()) {
            topicReported |= entry.GetSrcPath().EndsWith("/topic");
        }
        UNIT_ASSERT_C(topicReported, desc.ShortDebugString());
    }

    Y_UNIT_TEST(IdleRoundSkipsTheWalk) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1});
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == "[]"; }, "initial set replicated");

        // Our own changefeed and its initial scan move the source version for a while; wait until rounds stop walking.
        TString walk;
        ui32 quiet = 0;
        env.WaitFor([&] {
            const auto desc = env.WaitRound();
            UNIT_ASSERT_C(!desc.GetSchemaSync().HasRoundIssue(), desc.ShortDebugString());
            const auto current = desc.GetSchemaSync().GetLastWalkTime().ShortDebugString();
            quiet = current == walk ? quiet + 1 : 0;
            walk = current;
            return quiet >= 3;
        }, "idle rounds without a walk");

        auto desc = env.Describe();
        UNIT_ASSERT(desc.GetSchemaSync().HasVersion());
        const auto version = desc.GetSchemaSync().GetVersion();

        // After a restart the scope coverage is unknown: the first round walks, later ones skip again.
        env.RebootController();
        desc = env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetVersion(), version);
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 1);
        walk = desc.GetSchemaSync().GetLastWalkTime().ShortDebugString();
        env.WaitRound();
        desc = env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetLastWalkTime().ShortDebugString(), walk);

        env.Exec(env.Source, "CREATE TABLE `/Root/src/t2` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetObjectCount() == 2; }, "walk after a version change");
        desc = env.Describe();
        UNIT_ASSERT_GT(desc.GetSchemaSync().GetVersion(), version);
        UNIT_ASSERT_VALUES_UNEQUAL(desc.GetSchemaSync().GetLastWalkTime().ShortDebugString(), walk);
    }

    // DDL elsewhere in the source database moves its version; such walks are throttled and the version is kept.
    Y_UNIT_TEST(ExternalDdlWalkIsThrottled) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1}, "/Root/src", {}, {}, "root@builtin", 3600);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == "[]"; }, "initial set replicated");

        TString walk;
        ui32 quiet = 0;
        env.WaitFor([&] {
            const auto desc = env.WaitRound();
            const auto current = desc.GetSchemaSync().GetLastWalkTime().ShortDebugString();
            quiet = current == walk ? quiet + 1 : 0;
            walk = current;
            return quiet >= 3;
        }, "idle rounds without a walk");
        const auto version = env.Describe().GetSchemaSync().GetVersion();

        env.Exec(env.Source, "CREATE TABLE `/Root/other` (key Uint32, value Utf8, PRIMARY KEY (key));");
        for (int i = 0; i < 3; ++i) {
            const auto desc = env.WaitRound();
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetLastWalkTime().ShortDebugString(), walk, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetVersion(), version, desc.ShortDebugString());
        }

        // A restart walks once whatever the throttle: the held-back change was not lost.
        env.RebootController();
        env.WaitFor([&] {
            return env.WaitRound().GetSchemaSync().GetLastWalkTime().ShortDebugString() != walk;
        }, "the held-back walk");
        UNIT_ASSERT_GT(env.Describe().GetSchemaSync().GetVersion(), version);
    }

    Y_UNIT_TEST(RootThatIsATableFallsBackToFixedSet) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1}, "/Root/src/t1");
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return !desc.HasSchemaSync() && desc.TargetsSize() == 1;
        }, "fallback to the plain mode");
        UNIT_ASSERT_VALUES_EQUAL(env.Counters()["SchemaSyncRoundFailures"], 0);

        env.RebootController();
        const auto desc = env.Describe();
        UNIT_ASSERT(!desc.HasSchemaSync());
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 1);
    }

    Y_UNIT_TEST(FallbackAllowsSourceChange) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1}, "/Root/src/t1");
        const auto storedSchemaSync = [&] { return StoredSchemaSync(env); };
        env.WaitFor([&] { return !env.Describe().HasSchemaSync(); }, "fallback to the plain mode");
        env.WaitFor([&] { return !storedSchemaSync(); }, "fallback reported to SchemeShard");

        env.RebootController();
        env.RebootDestinationTablet(env.DestinationSchemeShard());

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        UNIT_ASSERT(!storedSchemaSync());

        env.RebootDestinationTablet(env.DestinationSchemeShard());
        UNIT_ASSERT(!storedSchemaSync());

        AlterSourceEndpoint(env);
        UNIT_ASSERT(!env.Describe().HasSchemaSync());
    }

    // Rounds fail on a missing root and keep running while paused until the first one completes.
    void PauseBeforeFirstRound(TSchemaSyncEnv& env) {
        env.WaitFor([&] { return env.Describe().GetSchemaSync().HasRoundIssue(); }, "failed round");
        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        UNIT_ASSERT(StoredSchemaSync(env));
    }

    Y_UNIT_TEST(FallbackAfterPauseAllowsSourceChange) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src/t1");
        PauseBeforeFirstRound(env);

        env.Exec(env.Source, CreateT1);
        env.WaitFor([&] { return !env.Describe().HasSchemaSync(); }, "fallback while paused");
        env.WaitFor([&] { return !StoredSchemaSync(env); }, "fallback reported to SchemeShard");

        AlterSourceEndpoint(env);
        UNIT_ASSERT(!env.Describe().HasSchemaSync());
    }

    // YDBBUGS-1535: the endpoint reaches another cluster whose database holds the same paths.
    Y_UNIT_TEST(ForeignSourceDatabaseKeepsReplica) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1, CreateDir});
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitRound();
        const auto identity = StoredDatabaseIdentity(env);
        UNIT_ASSERT_C(identity, "source database identity not stored");
        const auto ids = TargetsByPath(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 2);

        // The destination cluster plays the foreign database: same paths, other rows.
        env.Exec(env.Destination, CreateT1);
        env.Exec(env.Destination, CreateDir);
        env.ExecData(env.Destination, "INSERT INTO `/Root/src/t1` (key, value) VALUES (2, 'foreign');");
        SetStoredEndpoint(env, env.Destination.GetEndpoint());
        env.RebootController();
        AssertReplicaKept(env, ids, "Source database identity changed");
        UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), identity);

        SetStoredEndpoint(env, env.Source.GetEndpoint());
        AssertRecovered(env, ids);
    }

    // A tenant database has no identity of its own: the scope root tells the foreign one apart.
    Y_UNIT_TEST(ForeignSourceRootKeepsReplicaWithoutDatabaseIdentity) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1, CreateDir});
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitRound();
        const auto roots = StoredRootIdentities(env);
        UNIT_ASSERT_STRING_CONTAINS(roots, "/Root/src=");
        const auto ids = TargetsByPath(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 2);

        env.Exec(env.Destination, CreateT1);
        env.Exec(env.Destination, CreateDir);
        env.ExecData(env.Destination, "INSERT INTO `/Root/src/t1` (key, value) VALUES (2, 'foreign');");
        SetStoredEndpoint(env, env.Destination.GetEndpoint());
        RebootWithoutDatabaseIdentity(env, "Source root identity changed: /Root/src");
        AssertReplicaKept(env, ids, "Source root identity changed: /Root/src");
        UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), roots);

        SetStoredEndpoint(env, env.Source.GetEndpoint());
        AssertRecovered(env, ids);
    }

    // A stream create resumed after a restart waits for a round that checked the source.
    Y_UNIT_TEST(ResumedStreamCreateWaitsForSourceCheck) {
        TSchemaSyncEnv env;
        env.SetCreateStreamLimit(0);
        env.Exec(env.Source, CreateT1);
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 1 && desc.GetTargets(0).GetSrcStreamName();
        }, "stream name assigned");
        UNIT_ASSERT(StoredDatabaseIdentity(env));
        const auto ids = TargetsByPath(env.Describe());

        env.Exec(env.Destination, CreateT1);
        SetStoredEndpoint(env, env.Destination.GetEndpoint());
        env.RebootController();
        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetRoundIssue().Contains("Source database identity changed"); },
            "identity mismatch");
        Sleep(TDuration::Seconds(3));
        env.PokeCreateStreamQueue();
        Sleep(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetDescription("/Root/src/t1").GetPathDescription().GetTable().CdcStreamsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(TargetsByPath(env.Describe()), ids);

        SetStoredEndpoint(env, env.Source.GetEndpoint());
        env.RebootController();
        env.PokeCreateStreamQueue();
        env.WaitFor([&] {
            return env.Source.GetDescription("/Root/src/t1").GetPathDescription().GetTable().CdcStreamsSize() == 1;
        }, "stream created at the source");
        UNIT_ASSERT_VALUES_EQUAL(TargetsByPath(env.Describe()), ids);
    }

    // A queued create must not run once a round shows another object tree at the scope root.
    Y_UNIT_TEST(SourceMismatchStopsQueuedStreamCreate) {
        TSchemaSyncEnv env;
        env.SetCreateStreamLimit(0);
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, CreateT1);
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 1 && desc.GetTargets(0).GetSrcStreamName();
        }, "stream name assigned");
        env.WaitFor([&] { return StoredRootIdentities(env).Contains("/Root/src="); }, "root identity stored");

        env.Exec(env.Source, "DROP TABLE `/Root/src/t1`;");
        env.Source.RunCall([&] {
            UNIT_ASSERT_VALUES_EQUAL(env.Source.RmDir("/Root", "src"), NMsgBusProxy::MSTATUS_OK);
            UNIT_ASSERT_VALUES_EQUAL(env.Source.MkDir("/Root", "src"), NMsgBusProxy::MSTATUS_OK);
        });
        env.Exec(env.Source, CreateT1);
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetRoundIssue().Contains("Source root identity changed: /Root/src"); },
            "root mismatch");
        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        Sleep(TDuration::Seconds(3));
        env.PokeCreateStreamQueue();
        Sleep(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(env.Source.GetDescription("/Root/src/t1").GetPathDescription().GetTable().CdcStreamsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 1);
    }

    // A catalog without identities (an upgrade) must not adopt a source that conflicts with it.
    Y_UNIT_TEST(UpgradedCatalogKeepsReplicaOnConflict) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1, CreateDir});
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitRound();
        const auto identity = StoredDatabaseIdentity(env);
        UNIT_ASSERT(identity);
        const auto ids = TargetsByPath(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 2);

        env.Exec(env.Destination, CreateT1);
        env.Exec(env.Destination, CreateDir);
        SetStoredEndpoint(env, env.Destination.GetEndpoint());
        RebootWithoutDatabaseIdentity(env, "Source identity not adopted", true);
        AssertReplicaKept(env, ids, "Source identity not adopted");
        UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
        UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), "");

        SetStoredEndpoint(env, env.Source.GetEndpoint());
        AssertRecovered(env, ids);
        env.WaitFor([&] { return StoredDatabaseIdentity(env) == identity; }, "own identity adopted");
    }

    // PAUSED runs no walks; a create waiting for a source check gets a check-only round.
    Y_UNIT_TEST(PauseWithPendingStreamCreateCompletes) {
        TSchemaSyncEnv env;
        env.SetCreateStreamLimit(0);
        env.Exec(env.Source, CreateT1);
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 1 && desc.GetTargets(0).GetSrcStreamName();
        }, "stream name assigned");
        env.WaitRound();

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        env.WaitFor([&] {
            env.PokeCreateStreamQueue();
            return env.Describe().GetState().HasPaused();
        }, "paused");
        env.WaitFor([&] {
            return env.Source.GetDescription("/Root/src/t1").GetPathDescription().GetTable().CdcStreamsSize() == 1;
        }, "stream created at the source");
    }

    // A check-only round under PAUSE verifies the stored scope root too, not only the database.
    Y_UNIT_TEST(PauseAfterRootMismatchKeepsCreateBlocked) {
        TSchemaSyncEnv env;
        env.SetCreateStreamLimit(0);
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, CreateT1);
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 1 && desc.GetTargets(0).GetSrcStreamName();
        }, "stream name assigned");
        env.WaitFor([&] { return StoredRootIdentities(env).Contains("/Root/src="); }, "root identity stored");
        UNIT_ASSERT(StoredDatabaseIdentity(env));

        env.Exec(env.Source, "DROP TABLE `/Root/src/t1`;");
        env.Source.RunCall([&] {
            UNIT_ASSERT_VALUES_EQUAL(env.Source.RmDir("/Root", "src"), NMsgBusProxy::MSTATUS_OK);
            UNIT_ASSERT_VALUES_EQUAL(env.Source.MkDir("/Root", "src"), NMsgBusProxy::MSTATUS_OK);
        });
        env.Exec(env.Source, CreateT1);
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetRoundIssue().Contains("Source root identity changed: /Root/src"); },
            "root mismatch");

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.SetCreateStreamLimit(1);
        for (int i = 0; i < 5; ++i) {
            env.PokeCreateStreamQueue();
            Sleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT_STRING_CONTAINS(env.Describe().GetSchemaSync().GetRoundIssue(), "Source root identity changed: /Root/src");
        UNIT_ASSERT_VALUES_EQUAL(env.Source.GetDescription("/Root/src/t1").GetPathDescription().GetTable().CdcStreamsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 1);
    }

    // Creation TxIds can repeat across clusters: one matching object does not let an upgraded catalog adopt a source.
    Y_UNIT_TEST(UpgradedCatalogNeedsEveryObjectToAdopt) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1, CreateDir});
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitRound();
        const auto ids = TargetsByPath(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 2);

        // Paused, nothing walks: the catalog loses its identities as one from before the upgrade.
        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        SetStoredDatabaseIdentity(env, "");
        ClearStoredRootIdentities(env);
        env.RebootController();

        // The source now holds t1 with the same TxId and no d/t2, as a foreign one with a colliding TxId would.
        env.Exec(env.Source, "DROP TABLE `/Root/src/d/t2`;");
        NKikimrSchemeOp::TReplicationDescription resume;
        resume.MutableState()->MutableStandBy();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(resume), NKikimrScheme::StatusAccepted);
        AssertReplicaKept(env, ids, "Source identity not adopted: the replicated table /Root/src/d/t2 is not in the source");
        UNIT_ASSERT_GT(env.Counters()["SchemaSyncRoundFailures"], 0);
        UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
        UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), "");
    }

    // An object without a stored identity proves nothing without its stream: a foreign database is not adopted.
    Y_UNIT_TEST(UpgradedCatalogNeedsAVerifiedObject) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1});
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitRound();
        const auto ids = TargetsByPath(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 1);

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        SetStoredDatabaseIdentity(env, "");
        ClearStoredRootIdentities(env);
        UpdateStoredObject(env, "/Root/src/t1", "'('SrcIdentity (String '\"\"))"); // adopted, replacement walk pending
        // Another database with a finished t1 answers at the endpoint; an alter would restore the stored one.
        env.Exec(env.Destination, CreateT1);
        SetStoredEndpoint(env, env.Destination.GetEndpoint());
        const auto rid = env.GetReplicationId();
        env.LocalQuery(Sprintf(R"((
            (let r '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications r '('('State (Uint8 '%u)) '('DesiredState (Uint8 '%u))))))
        ))", rid, static_cast<ui32>(TReplication::EState::Ready), static_cast<ui32>(TReplication::EState::Ready)));
        env.RebootController();

        const TString issue = "Source identity not adopted: /Root/src/t1 lacks changefeed";
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetRoundIssue().Contains(issue); }, issue);
        for (int i = 0; i < 5; ++i) {
            Sleep(TDuration::Seconds(1));
            const auto desc = env.Describe();
            UNIT_ASSERT_STRING_CONTAINS_C(desc.GetSchemaSync().GetRoundIssue(), issue, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetConnectionParams().GetEndpoint(), env.Destination.GetEndpoint());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(TargetsByPath(desc), ids, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
            UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), "");
        }
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/t1"), OwnRowYson);
    }

    // The original source still holds the object's changefeed: its identity is filled and the target kept.
    Y_UNIT_TEST(UpgradedCatalogVerifiesAnUnidentifiedObject) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1});
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitRound();
        const auto ids = TargetsByPath(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 1);
        const auto identity = StoredDatabaseIdentity(env);
        UNIT_ASSERT(identity);

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        SetStoredDatabaseIdentity(env, "");
        ClearStoredRootIdentities(env);
        UpdateStoredObject(env, "/Root/src/t1", "'('SrcIdentity (String '\"\"))"); // adopted, replacement walk pending
        env.RebootController();

        NKikimrSchemeOp::TReplicationDescription resume;
        resume.MutableState()->MutableStandBy();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(resume), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return StoredDatabaseIdentity(env) == identity; }, "own identity adopted");
        env.WaitRound();
        const auto desc = env.WaitRound();
        UNIT_ASSERT_C(!desc.GetSchemaSync().HasRoundIssue(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString()); // active, no issue
        UNIT_ASSERT_VALUES_EQUAL_C(TargetsByPath(desc), ids, desc.ShortDebugString());
        env.ExecData(env.Source, "INSERT INTO `/Root/src/t1` (key, value) VALUES (2, 'later');");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["own"]];[[2u];["later"]]])";
        }, "later row replicated");
    }

    // A re-created table lost its changefeed: another object's stream verifies the source, so its target is replaced.
    Y_UNIT_TEST(UpgradedCatalogReplacesAnUnverifiedObject) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1, CreateDir});
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitRound();
        const auto before = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(before.TargetsSize(), 2);
        const auto identity = StoredDatabaseIdentity(env);
        UNIT_ASSERT(identity);
        THashMap<TString, ui64> ids;
        for (const auto& target : before.GetTargets()) {
            ids[target.GetDstPath()] = target.GetId();
        }

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        SetStoredDatabaseIdentity(env, "");
        ClearStoredRootIdentities(env);
        UpdateStoredObject(env, "/Root/src/t1", "'('SrcIdentity (String '\"\"))"); // adopted, replacement walk pending
        env.RebootController();
        env.Exec(env.Source, "DROP TABLE `/Root/src/t1`;");
        env.Exec(env.Source, CreateT1);

        NKikimrSchemeOp::TReplicationDescription resume;
        resume.MutableState()->MutableStandBy();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(resume), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return StoredDatabaseIdentity(env) == identity; }, "own identity adopted");
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return AnyOf(desc.GetTargets(), [&](const auto& target) {
                return target.GetDstPath() == "/Root/dst/t1" && target.GetId() != ids["/Root/dst/t1"];
            });
        }, "stale target replaced");
        const auto desc = env.Describe();
        THashMap<TString, ui64> after;
        for (const auto& target : desc.GetTargets()) {
            after[target.GetDstPath()] = target.GetId();
        }
        UNIT_ASSERT_C(after.contains("/Root/dst/d/t2"), "unaffected target kept");
        UNIT_ASSERT_VALUES_EQUAL(after.at("/Root/dst/d/t2"), ids["/Root/dst/d/t2"]);
        env.ExecData(env.Source, "INSERT INTO `/Root/src/t1` (key, value) VALUES (2, 'later');");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == R"([[[2u];["later"]]])"; },
            "re-created table replicated");
    }

    // A partial first walk left a target: the upgrade still checks the source before adopting it.
    Y_UNIT_TEST(UpgradedCatalogAfterPartialFirstWalkNeedsAVerifiedObject) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1});
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitRound();
        const auto ids = TargetsByPath(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 1);

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        SetStoredDatabaseIdentity(env, "");
        ClearStoredRootIdentities(env);
        const auto rid = env.GetReplicationId();
        env.LocalQuery(Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu))))
            (return (AsList (UpdateRow 'SchemaSync key '('('InitialRoundDone (Bool 'false))))))
        ))", rid));
        // Another database with another t1 answers at the endpoint; an alter would restore the stored one.
        env.Exec(env.Destination, CreateT1);
        SetStoredEndpoint(env, env.Destination.GetEndpoint());
        env.LocalQuery(Sprintf(R"((
            (let r '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications r '('('State (Uint8 '%u)) '('DesiredState (Uint8 '%u))))))
        ))", rid, static_cast<ui32>(TReplication::EState::Ready), static_cast<ui32>(TReplication::EState::Ready)));
        env.RebootController();

        const TString issue = "Source identity not adopted";
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetRoundIssue().Contains(issue); }, issue);
        for (int i = 0; i < 5; ++i) {
            Sleep(TDuration::Seconds(1));
            const auto desc = env.Describe();
            UNIT_ASSERT_STRING_CONTAINS_C(desc.GetSchemaSync().GetRoundIssue(), issue, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetConnectionParams().GetEndpoint(), env.Destination.GetEndpoint());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(TargetsByPath(desc), ids, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
            UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), "");
        }
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/t1"), OwnRowYson);
    }

    // A cluster-local TxId match is not enough: the object at the path must be of the replicated kind.
    Y_UNIT_TEST(UpgradedCatalogComparesObjectKind) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1, CreateDir});
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitRound();
        const auto ids = TargetsByPath(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 2);

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        SetStoredDatabaseIdentity(env, "");
        ClearStoredRootIdentities(env);
        // The catalog replicated a topic at t1; the source holds a table there with the same TxId.
        SetStoredObjectKind(env, "/Root/src/t1", TReplication::ETargetKind::Topic);
        env.RebootController();

        NKikimrSchemeOp::TReplicationDescription resume;
        resume.MutableState()->MutableStandBy();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(resume), NKikimrScheme::StatusAccepted);
        AssertReplicaKept(env, ids, "Source identity not adopted: /Root/src/t1 is not a topic in the source");
        UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
        UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), "");
    }

    // TxIds repeat across clusters: a followed topic whose creation step is disputed proves no source.
    void CheckDisputedTopicCreation(EGate gate, bool thenDenied = false) {
        const TString topic = "/Root/src/topic";
        TSchemaSyncEnv env(true, TSchemaSyncEnv::TopicFlags(), {"CREATE TOPIC `/Root/src/topic`;"}, "/Root/src", {}, "[::1]");
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 1 && desc.GetSchemaSync().GetObjectCount() == 1 && !desc.GetSchemaSync().ObjectsSize();
        }, "topic target");
        env.WaitRound();
        const auto ids = TargetsByPath(env.Describe());

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        SetStoredDatabaseIdentity(env, "");
        ClearStoredRootIdentities(env);
        env.RebootController();

        auto& runtime = env.Source.GetRuntime();
        const auto schemeCache = runtime.GetLocalServiceId(MakeSchemeCacheID());
        auto mode = std::make_shared<std::atomic<EGate>>(gate);
        runtime.RegisterService(MakeSchemeCacheID(), runtime.Register(new TCreationStepGate(schemeCache, topic, mode)));
        NKikimrSchemeOp::TReplicationDescription resume;
        resume.MutableState()->MutableStandBy();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(resume), NKikimrScheme::StatusAccepted);

        const TString issue = "Source identity not adopted: listing and describe disagree on the creation of " + topic;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetRoundIssue().Contains(issue); }, issue);
        for (int i = 0; i < 5; ++i) {
            Sleep(TDuration::Seconds(1));
            const auto desc = env.Describe();
            UNIT_ASSERT_STRING_CONTAINS_C(desc.GetSchemaSync().GetRoundIssue(), issue, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(TargetsByPath(desc), ids, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
            UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), "");
        }

        if (thenDenied) {
            // A later poll starts without the dispute: errors alone still tie nothing to the listing.
            mode->store(EGate::Denied);
            const TString undescribed = "Source identity not adopted: " + topic + " could not be described";
            env.WaitFor([&] { return env.Describe().GetSchemaSync().GetRoundIssue().Contains(undescribed); }, undescribed);
            for (int i = 0; i < 5; ++i) {
                Sleep(TDuration::Seconds(1));
                const auto desc = env.Describe();
                UNIT_ASSERT_STRING_CONTAINS_C(desc.GetSchemaSync().GetRoundIssue(), undescribed, desc.ShortDebugString());
                UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
                UNIT_ASSERT_VALUES_EQUAL_C(TargetsByPath(desc), ids, desc.ShortDebugString());
                UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
                UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), "");
            }
        }

        // Once listing and describe agree, the source is adopted and the target stays.
        runtime.RegisterService(MakeSchemeCacheID(), schemeCache);
        env.WaitFor([&] { return StoredDatabaseIdentity(env) != ""; }, "identity adopted");
        UNIT_ASSERT_VALUES_EQUAL(TargetsByPath(env.Describe()), ids);
    }

    Y_UNIT_TEST(UpgradedCatalogWaitsOutDisputedTopicCreation) {
        CheckDisputedTopicCreation(EGate::LaterStep);
    }

    // A describe error on a later retry does not hide the dispute an earlier describe found.
    Y_UNIT_TEST(UpgradedCatalogWaitsOutDisputeFollowedByDescribeErrors) {
        CheckDisputedTopicCreation(EGate::LaterStepOrDenied);
    }

    // A dispute in one poll and only describe errors in the next: the upgraded catalog still adopts nothing.
    Y_UNIT_TEST(UpgradedCatalogWaitsOutDescribeErrorsAfterDispute) {
        CheckDisputedTopicCreation(EGate::LaterStep, true);
    }

    // Path, kind and TxId are cluster-local: the changefeed the controller made on the table is not.
    Y_UNIT_TEST(UpgradedCatalogNeedsTheTableChangefeed) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1});
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitRound();
        const auto ids = TargetsByPath(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 1);
        const TString stream = env.Describe().GetTargets(0).GetSrcStreamName();
        UNIT_ASSERT(stream);

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        SetStoredDatabaseIdentity(env, "");
        ClearStoredRootIdentities(env);
        env.RebootController();

        // The source now holds t1 with the same TxId and without the changefeed, as a foreign one would.
        env.Exec(env.Source, TStringBuilder() << "ALTER TABLE `/Root/src/t1` DROP CHANGEFEED `" << stream << "`;");
        NKikimrSchemeOp::TReplicationDescription resume;
        resume.MutableState()->MutableStandBy();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(resume), NKikimrScheme::StatusAccepted);
        const TString issue = "Source identity not adopted: /Root/src/t1 lacks changefeed " + stream;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetRoundIssue().Contains(issue); }, issue);
        for (int i = 0; i < 5; ++i) {
            Sleep(TDuration::Seconds(1));
            const auto desc = env.Describe();
            UNIT_ASSERT_STRING_CONTAINS_C(desc.GetSchemaSync().GetRoundIssue(), issue, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(TargetsByPath(desc), ids, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
            UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), "");
        }

        env.Exec(env.Source, TStringBuilder() << "ALTER TABLE `/Root/src/t1` ADD CHANGEFEED `" << stream
            << "` WITH (MODE = 'UPDATES', FORMAT = 'JSON');");
        env.WaitFor([&] { return StoredDatabaseIdentity(env) != ""; }, "identity adopted");
        UNIT_ASSERT_VALUES_EQUAL(TargetsByPath(env.Describe()), ids);
    }

    // A refused adoption retries like a failed round, not after the full poll interval.
    Y_UNIT_TEST(RefusedAdoptionRetriesSoon) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1}, "/Root/src", {}, {}, "root@builtin", 0, 600);
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        const auto ids = TargetsByPath(env.Describe());
        const TString stream = env.Describe().GetTargets(0).GetSrcStreamName();
        UNIT_ASSERT(stream);

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        SetStoredDatabaseIdentity(env, "");
        ClearStoredRootIdentities(env);
        env.RebootController();

        env.Exec(env.Source, TStringBuilder() << "ALTER TABLE `/Root/src/t1` DROP CHANGEFEED `" << stream << "`;");
        NKikimrSchemeOp::TReplicationDescription resume;
        resume.MutableState()->MutableStandBy();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(resume), NKikimrScheme::StatusAccepted);
        const TString issue = "Source identity not adopted: /Root/src/t1 lacks changefeed " + stream;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetRoundIssue().Contains(issue); }, issue);

        env.Exec(env.Source, TStringBuilder() << "ALTER TABLE `/Root/src/t1` ADD CHANGEFEED `" << stream
            << "` WITH (MODE = 'UPDATES', FORMAT = 'JSON');");
        env.WaitFor([&] { return StoredDatabaseIdentity(env) != ""; }, "identity adopted within the failure retry",
            TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(TargetsByPath(env.Describe()), ids);
    }

    // B answers the listings, A only DescribeTable: A's changefeed does not vouch for B's table with the same TxId.
    Y_UNIT_TEST(UpgradedCatalogChecksTheChangefeedOnTheListedTable) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1});
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitRound();
        const auto ids = TargetsByPath(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 1);

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        SetStoredDatabaseIdentity(env, "");
        ClearStoredRootIdentities(env);
        env.RebootController();

        auto& runtime = env.Source.GetRuntime();
        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TDescribeStepGate(txProxy, "/Root/src/t1")));
        NKikimrSchemeOp::TReplicationDescription resume;
        resume.MutableState()->MutableStandBy();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(resume), NKikimrScheme::StatusAccepted);
        const TString issue = "Source identity not adopted: listing and describe disagree on the creation of /Root/src/t1";
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetRoundIssue().Contains(issue); }, issue);
        for (int i = 0; i < 5; ++i) {
            Sleep(TDuration::Seconds(1));
            const auto desc = env.Describe();
            UNIT_ASSERT_STRING_CONTAINS_C(desc.GetSchemaSync().GetRoundIssue(), issue, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(TargetsByPath(desc), ids, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
            UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), "");
        }

        runtime.RegisterService(MakeTxProxyID(), txProxy);
        env.WaitFor([&] { return StoredDatabaseIdentity(env) != ""; }, "identity adopted");
        UNIT_ASSERT_VALUES_EQUAL(TargetsByPath(env.Describe()), ids);
    }

    // A paused catalog without identities has nothing to verify: the waiting create needs a walk that checks the source.
    Y_UNIT_TEST(PausedLegacyCatalogWaitsForSourceCheck) {
        TSchemaSyncEnv env;
        env.SetCreateStreamLimit(0);
        env.Exec(env.Source, CreateT1);
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 1 && desc.GetTargets(0).GetSrcStreamName();
        }, "stream name assigned");
        env.WaitRound();

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        RebootWithoutDatabaseIdentity(env, "No stored source identity to verify", true);

        env.SetCreateStreamLimit(1);
        for (int i = 0; i < 5; ++i) {
            env.PokeCreateStreamQueue();
            Sleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT_STRING_CONTAINS(env.Describe().GetSchemaSync().GetRoundIssue(), "No stored source identity to verify");
        UNIT_ASSERT_VALUES_EQUAL(env.Source.GetDescription("/Root/src/t1").GetPathDescription().GetTable().CdcStreamsSize(), 0);

        // RESUME walks, but a TxId match is cluster-local and the pending create proves nothing: still refused.
        NKikimrSchemeOp::TReplicationDescription resume;
        resume.MutableState()->MutableStandBy();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(resume), NKikimrScheme::StatusAccepted);
        const TString issue = "Source identity not adopted: no replicated object was verified at the source"
            " (/Root/src/t1 waits for its stream to be created)";
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetRoundIssue().Contains(issue); }, issue);
        for (int i = 0; i < 5; ++i) {
            env.PokeCreateStreamQueue();
            Sleep(TDuration::Seconds(1));
            UNIT_ASSERT_STRING_CONTAINS(env.Describe().GetSchemaSync().GetRoundIssue(), issue);
        }
        UNIT_ASSERT_VALUES_EQUAL(env.Source.GetDescription("/Root/src/t1").GetPathDescription().GetTable().CdcStreamsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");

        // A create that ran before the upgrade left the stream: it is on the listed table, so the source is adopted.
        const TString stream = env.Describe().GetTargets(0).GetSrcStreamName();
        env.Exec(env.Source, TStringBuilder() << "ALTER TABLE `/Root/src/t1` ADD CHANGEFEED `" << stream
            << "` WITH (MODE = 'UPDATES', FORMAT = 'JSON');");
        env.WaitFor([&] { return StoredDatabaseIdentity(env) != ""; }, "identity adopted");

        // The queued create replays on the existing changefeed and replication goes on.
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] {
            env.PokeCreateStreamQueue();
            return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson;
        }, "row replicated through the existing changefeed");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Source.GetDescription("/Root/src/t1").GetPathDescription().GetTable().CdcStreamsSize(), 1);
    }

    // A pending create is no evidence: a foreign table with the same path and TxId gets no identity and no stream.
    Y_UNIT_TEST(UpgradedCatalogPendingStreamIsNoEvidence) {
        TSchemaSyncEnv env;
        env.SetCreateStreamLimit(0);
        env.Exec(env.Source, CreateT1);
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 1 && desc.GetTargets(0).GetSrcStreamName();
        }, "stream name assigned");
        env.WaitRound();
        const auto ids = TargetsByPath(env.Describe());

        // PAUSE does not end while the create waits: it only stops the walks before the catalog loses its identities.
        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        SetStoredDatabaseIdentity(env, "");
        ClearStoredRootIdentities(env);
        // Another database holds t1 with the TxId the catalog stored, as a colliding one would.
        env.Exec(env.Destination, CreateT1);
        const ui64 txId = env.Destination.GetDescription("/Root/src/t1").GetPathDescription().GetSelf().GetCreateTxId();
        UpdateStoredObject(env, "/Root/src/t1", Sprintf("'('SrcIdentity (String '\"%lu\"))", txId));
        SetStoredEndpoint(env, env.Destination.GetEndpoint());
        const auto rid = env.GetReplicationId();
        env.LocalQuery(Sprintf(R"((
            (let r '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications r '('('State (Uint8 '%u)) '('DesiredState (Uint8 '%u))))))
        ))", rid, static_cast<ui32>(TReplication::EState::Ready), static_cast<ui32>(TReplication::EState::Ready)));
        env.RebootController();
        env.SetCreateStreamLimit(1);

        const TString issue = "Source identity not adopted: no replicated object was verified at the source"
            " (/Root/src/t1 waits for its stream to be created)";
        env.WaitFor([&] {
            env.PokeCreateStreamQueue();
            return env.Describe().GetSchemaSync().GetRoundIssue().Contains(issue);
        }, issue);
        for (int i = 0; i < 5; ++i) {
            env.PokeCreateStreamQueue();
            Sleep(TDuration::Seconds(1));
            const auto desc = env.Describe();
            UNIT_ASSERT_STRING_CONTAINS_C(desc.GetSchemaSync().GetRoundIssue(), issue, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetConnectionParams().GetEndpoint(), env.Destination.GetEndpoint());
            UNIT_ASSERT_VALUES_EQUAL_C(TargetsByPath(desc), ids, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
            UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), "");
        }
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetDescription("/Root/src/t1").GetPathDescription().GetTable().CdcStreamsSize(), 0);
    }

    // YDBBUGS-1536: rounds that cannot describe the root keep the targets.
    Y_UNIT_TEST(UndescribableRootKeepsTargets) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1, CreateDir});
        env.ExecData(env.Source, OwnRow);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == OwnRowYson; }, "own row replicated");
        env.WaitRound();
        const auto ids = TargetsByPath(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 2);

        // A database without /Root/src, and no identity to tell it apart.
        SetStoredEndpoint(env, env.Destination.GetEndpoint());
        RebootWithoutDatabaseIdentity(env, "Cannot describe root /Root/src");
        AssertReplicaKept(env, ids, "Cannot describe root /Root/src");

        SetStoredEndpoint(env, env.Source.GetEndpoint());
        AssertRecovered(env, ids);
    }

    // The stored config of a controller that fell back but did not tell SchemeShard.
    Y_UNIT_TEST(FallbackReportedAfterRestart) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src/t1");
        PauseBeforeFirstRound(env);

        SetControllerSchemaSync(env, false);
        UNIT_ASSERT(StoredSchemaSync(env));

        env.RebootController();
        UNIT_ASSERT(!env.Describe().HasSchemaSync());
        env.WaitFor([&] { return !StoredSchemaSync(env); }, "fallback reported after the restart");
        AlterSourceEndpoint(env);
    }

    // A legacy worker error held before the first walk: the fallback leaves no round to decide it.
    Y_UNIT_TEST(FallbackFailsHeldWorkerError) {
        TSchemaSyncEnv env(false, LegacyFlags(), {CreateT1}, "/Root/src/t1");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst"); }, "legacy target");
        const auto tid = *TargetIds(env.Describe()).begin();
        env.LocalQuery(Sprintf(R"((
            (let t '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Targets t '('('HeldError (Utf8 '"held worker error"))))))
        ))", env.GetReplicationId(), tid));
        SetControllerSchemaSync(env, true);
        env.RebootController();

        env.WaitFor([&] { return !env.Describe().HasSchemaSync(); }, "fallback to the plain mode");
        auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_STRING_CONTAINS(desc.ShortDebugString(), "held worker error");
        UNIT_ASSERT(!HeldError(env, tid));
        const auto state = env.LocalQuery(Sprintf(R"((
            (let r '('('Id (Uint64 '%lu))))
            (return (AsList (SetResult 'R (SelectRow 'Replications r '('State)))))
        ))", env.GetReplicationId())).GetValue().GetStruct(0).GetOptional().GetOptional().GetStruct(0).GetOptional().GetUint32();
        UNIT_ASSERT_VALUES_EQUAL(state, static_cast<ui32>(TReplication::EState::Error)); // durable for the next boot
    }

    // One held index error among many unadoptable legacy tables: only its own base table confirms it.
    Y_UNIT_TEST(LegacyHeldIndexErrorAmongUnadoptable) {
        TVector<TString> creates;
        for (int i = 1; i <= 5; ++i) {
            creates.push_back(Sprintf("CREATE TABLE `/Root/src/t%d` (key Uint32, value Utf8, PRIMARY KEY (key),"
                " INDEX by_value GLOBAL SYNC ON (value));", i));
        }
        TSchemaSyncEnv env(false, LegacyFlags(), creates);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 10; }, "legacy targets");
        ui64 heldTid = 0;
        const auto legacy = env.Describe();
        for (const auto& target : legacy.GetTargets()) {
            if (target.GetSrcPath().StartsWith("/Root/src/t3/")) {
                heldTid = target.GetId();
            }
        }
        UNIT_ASSERT(heldTid);

        // Paused: no worker runs on the dropped sources.
        NKikimrSchemeOp::TReplicationDescription paused;
        paused.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(paused), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        for (int i = 2; i <= 5; ++i) {
            env.Exec(env.Source, Sprintf("DROP TABLE `/Root/src/t%d`;", i));
        }
        env.LocalQuery(Sprintf(R"((
            (let t '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Targets t '('('HeldError (Utf8 '"held worker error"))))))
        ))", env.GetReplicationId(), heldTid));
        SetControllerSchemaSync(env, true);
        env.RebootController();

        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasError();
        }, "held error confirmed");
        UNIT_ASSERT_STRING_CONTAINS(desc.GetState().GetError().ShortDebugString(), "held worker error");
        UNIT_ASSERT_STRING_CONTAINS(desc.GetState().GetError().ShortDebugString(), Sprintf("target #%lu", heldTid));
        UNIT_ASSERT(!HeldError(env, heldTid));
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString()); // t1 adopted
    }

    // A controller without the catalog made the targets (rolling upgrade): unmarked destinations, no catalog rows.
    Y_UNIT_TEST(LegacyTargetsAreAdopted) {
        TSchemaSyncEnv env(false, LegacyFlags(), {
            "CREATE TABLE `/Root/src/t1` (key Uint32, value Utf8, PRIMARY KEY (key),"
            " INDEX by_value GLOBAL SYNC ON (value), INDEX by_async GLOBAL ASYNC ON (value));",
        });
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["a"]]])"; }, "legacy replication");
        const auto legacy = TargetIds(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(legacy.size(), 2);
        UNIT_ASSERT(!HasOwnerMark(env, "/Root/dst/t1"));

        StartCatalog(env);

        auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString()); // all active
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
        UNIT_ASSERT_C(IsNotReplicated(desc, "/Root/src/t1/by_async"), desc.ShortDebugString());

        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (2u, "b"u);)");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["a"]];[[2u];["b"]]])";
        }, "later writes");

        // The unmarked destination may be shared with another replication: it is detached, not dropped.
        env.Exec(env.Source, "DROP TABLE `/Root/src/t1`;");
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.TargetsSize() == 0 && desc.GetSchemaSync().GetObjectCount() == 0;
        }, "adopted targets follow the source drop");
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT(DstExists(env, "/Root/dst/t1"));
    }

    // The legacy discoverer joins child names to the configured root as is: /Root/src//t1.
    Y_UNIT_TEST(LegacyTargetUnderSlashedRootIsAdopted) {
        TSchemaSyncEnv env(false, LegacyFlags(), {CreateT1}, "/Root/src/");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst/t1"); }, "legacy target");
        auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetTargets(0).GetSrcPath(), "/Root/src//t1", desc.ShortDebugString());
        const auto legacy = TargetIds(desc);

        StartCatalog(env);

        desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
    }

    // The source was re-created while the old controller ran: the legacy target's changefeed is gone.
    // Without a persisted capability the stream probe would fail on the missing feed before adoption,
    // which the failed destination describe of the first walk defers past that walk.
    // DONE while the describe still fails keeps the unadopted row listed: the legacy target follows the old table.
    Y_UNIT_TEST_QUAD(LegacyTargetOfRecreatedSourceIsDetached, UnknownCapability, DoneWhileDeferred) {
        TSchemaSyncEnv env(false, LegacyFlags(), {CreateT1});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (1u, "old"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["old"]]])"; }, "legacy replication");
        const auto legacy = TargetIds(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(legacy.size(), 1);

        // Paused: the old controller does not fail on the dropped stream.
        UpgradeWhilePaused(env, *legacy.begin(), [&] {
            env.Exec(env.Source, "DROP TABLE `/Root/src/t1`;");
            env.Exec(env.Source, CreateT1);
            env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (2u, "new"u);)");
        }, UnknownCapability ? "(UpdateRow 'SrcStreams s '('('SchemaChanges (Null))))" : "");
        if (DoneWhileDeferred) {
            // A confirmed scan: nothing else keeps the row listed at DONE.
            env.LocalQuery(Sprintf(R"((
                (let t '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
                (return (AsList (UpdateRow 'Targets t '('('InitialSyncDone (Bool 'true))))))
            ))", env.GetReplicationId(), *legacy.begin()));
        }
        auto gate = GateDestinationDescribe(env, "/Root/dst/t1");
        gate.Fail->store(DoneWhileDeferred ? Max<ui32>() : 1);
        env.RebootController();

        if (DoneWhileDeferred) {
            env.WaitFor([&] {
                const auto d = env.Describe();
                return d.GetState().HasError() || (d.GetSchemaSync().GetInitialRoundDone() && d.GetSchemaSync().ObjectsSize() == 1);
            }, "deferred adoption");
            env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
                << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
            env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
            const auto d = env.Describe();
            UNIT_ASSERT_VALUES_EQUAL_C(d.GetSchemaSync().ObjectsSize(), 1, d.ShortDebugString());
            const auto& object = d.GetSchemaSync().GetObjects(0);
            UNIT_ASSERT_C(!object.HasTargetId(), d.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS_C(object.GetIssue(), "DONE before its legacy target was adopted", d.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/t1"), R"([[[1u];["old"]]])");
            return;
        }

        // The stale target leaves; the kept unmarked destination blocks the new table's join.
        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasError() || (!AnyOf(desc.GetTargets(), [&](const auto& t) { return legacy.contains(t.GetId()); })
                && desc.GetSchemaSync().ObjectsSize() == 1
                && desc.GetSchemaSync().GetObjects(0).GetIssue().Contains("owned by another replication"));
        }, "the stale target detached");
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(gate.Fail->load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/t1"), R"([[[1u];["old"]]])");
        UNIT_ASSERT(!HasOwnerMark(env, "/Root/dst/t1"));
    }

    // The first walks list the re-created source but cannot describe it yet: they must not release the stream probe.
    Y_UNIT_TEST(LegacyTargetWaitsForUndescribedSource) {
        TSchemaSyncEnv env(false, LegacyFlags(), {CreateT1});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (1u, "old"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["old"]]])"; }, "legacy replication");
        const auto legacy = TargetIds(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(legacy.size(), 1);

        UpgradeWhilePaused(env, *legacy.begin(), [&] {
            env.Exec(env.Source, "DROP TABLE `/Root/src/t1`;");
            env.Exec(env.Source, CreateT1);
        }, "(UpdateRow 'SrcStreams s '('('SchemaChanges (Null))))");
        auto closed = std::make_shared<std::atomic<bool>>(true);
        auto failed = std::make_shared<std::atomic<ui32>>(0);
        auto& source = env.Source.GetRuntime();
        source.RegisterService(MakeSchemeCacheID(), source.Register(new TSourceDescribeGate(
            source.GetLocalServiceId(MakeSchemeCacheID()), "/Root/src/t1", closed, failed)));
        env.RebootController();

        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasError() || desc.GetSchemaSync().GetInitialRoundDone();
        }, "first walk");
        for (int i = 0; i < 2 && !desc.GetState().HasError(); ++i) {
            desc = env.WaitRound();
        }
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
        UNIT_ASSERT_GT(failed->load(), 0);

        closed->store(false);
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasError() || !AnyOf(desc.GetTargets(), [&](const auto& t) { return legacy.contains(t.GetId()); });
        }, "the stale target detached");
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/t1"), R"([[[1u];["old"]]])");
    }

    // Adoption deferred by a source index build: Describe names the index.
    // Paused, so the legacy worker does not fail on the sync index add in ROW mode; the initial walk still runs.
    // At DONE the deferred row is not listed as unjoined: its legacy target replicates the table.
    Y_UNIT_TEST_TWIN(LegacyAdoptionShowsBuildingIndex, DoneWhileDeferred) {
        using namespace NResourceBroker;
        TSchemaSyncEnv env(false, LegacyFlags(), {CreateT1});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst/t1"); }, "legacy target");
        const auto legacy = TargetIds(env.Describe());
        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");

        // A task holding the whole build queue keeps the source index build from filling.
        auto& source = env.Source.GetRuntime();
        const auto edge = source.AllocateEdgeActor();
        source.Send(new IEventHandle(MakeResourceBrokerID(), edge, new TEvResourceBroker::TEvConfigRequest("queue_build_index")));
        const auto queue = source.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(edge)->Get()->QueueConfig;
        UNIT_ASSERT(queue && queue->GetLimit().HasCpu());
        source.Send(new IEventHandle(MakeResourceBrokerID(), edge, new TEvResourceBroker::TEvSubmitTask(
            "hold", {{queue->GetLimit().GetCpu(), 0}}, "build_index", 0, nullptr)));
        const auto hold = source.GrabEdgeEvent<TEvResourceBroker::TEvResourceAllocated>(edge)->Get()->TaskId;
        NYdb::NTable::TTableClient client(env.Source.GetDriver());
        auto session = client.CreateSession().GetValueSync().GetSession();
        auto build = session.ExecuteSchemeQuery("ALTER TABLE `/Root/src/t1` ADD INDEX by_value GLOBAL SYNC ON (value);");
        env.WaitFor([&] {
            return env.Source.GetDescription("/Root/src/t1").GetPathDescription().GetTable().TableIndexesSize() == 1;
        }, "source index under build");

        SetControllerSchemaSync(env, true);
        env.RebootController();
        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasError() || desc.GetSchemaSync().GetInitialRoundDone();
        }, "initial walk");
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 1, desc.ShortDebugString());
        const TString issue = desc.GetSchemaSync().GetObjects(0).GetIssue();
        UNIT_ASSERT_STRING_CONTAINS_C(issue, "by_value", desc.ShortDebugString());
        UNIT_ASSERT(!build.HasValue());

        if (DoneWhileDeferred) {
            env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
                << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
            env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
            desc = env.Describe();
            for (const auto& object : desc.GetSchemaSync().GetObjects()) {
                UNIT_ASSERT_C(!TStringBuf(object.GetIssue()).Contains("DONE before the object joined"), desc.ShortDebugString());
            }
        }

        source.Send(new IEventHandle(MakeResourceBrokerID(), edge, new TEvResourceBroker::TEvFinishTask(hold)));
        const auto built = build.GetValueSync();
        UNIT_ASSERT_C(built.IsSuccess(), built.GetIssues().ToString());
    }

    // A running table worker fails on the feed of a re-created source before the catalog has classified its target.
    // A missing feed at worker boot never gets this far: the registar stops on it.
    Y_UNIT_TEST(LegacyWorkerErrorWaitsForAdoption) {
        TSchemaSyncEnv env(false, LegacyFlags(), {CreateT1});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (1u, "old"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["old"]]])"; }, "legacy replication");
        const auto legacy = TargetIds(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(legacy.size(), 1);
        const auto tid = *legacy.begin();

        auto gate = GateDestinationDescribe(env, "/Root/dst/t1");
        gate.Closed->store(true);
        SetControllerSchemaSync(env, true);
        env.RebootController();

        // The walk is done and waits for the destination describe; the worker still runs.
        env.WaitFor([&] { return gate.Held->load() > 0; }, "destination describe held");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (2u, "old"u);)");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["old"]];[[2u];["old"]]])";
        }, "the worker runs");
        env.Exec(env.Source, "DROP TABLE `/Root/src/t1`;");
        env.Exec(env.Source, CreateT1);

        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasError() || HeldError(env, tid).has_value();
        }, "worker error held");
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_C(!desc.GetSchemaSync().GetInitialRoundDone(), desc.ShortDebugString());

        gate.Open(env);
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasError() || !AnyOf(desc.GetTargets(), [&](const auto& t) { return t.GetId() == tid; });
        }, "the stale target detached");
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/t1"), R"([[[1u];["old"]];[[2u];["old"]]])");
    }

    // An unanswered destination describe ends with the round's timeout; adoption waits for a later round.
    Y_UNIT_TEST(LegacyDestinationDescribeTimeoutEndsRound) {
        TSchemaSyncEnv env(false, LegacyFlags(), {CreateT1});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst/t1"); }, "legacy target");
        const auto legacy = TargetIds(env.Describe());

        auto gate = GateDestinationDescribe(env, "/Root/dst/t1");
        gate.Closed->store(true);
        SetControllerSchemaSync(env, true);
        env.RebootController();

        env.WaitFor([&] { return gate.Held->load() >= 2; }, "a round after the unanswered one", TDuration::Seconds(120));
        auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_C(desc.GetSchemaSync().GetInitialRoundDone(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 1, desc.ShortDebugString()); // pending
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());

        gate.Open(env);
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetSchemaSync().GetObjectCount() == 1 && desc.GetSchemaSync().ObjectsSize() == 0;
        }, "adopted", TDuration::Seconds(90));
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
    }

    // A stream created between the poller's describe and its result must not read as a re-created source.
    Y_UNIT_TEST(LegacyStreamCreatedDuringRoundIsAdopted) {
        TSchemaSyncEnv env(false, LegacyFlags(), {CreateT1});
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["a"]]])"; }, "legacy replication");
        const auto legacy = TargetIds(env.Describe());
        UNIT_ASSERT_VALUES_EQUAL(legacy.size(), 1);
        const auto tid = *legacy.begin();

        // The legacy controller stopped before creating its stream: the next boot creates it.
        UpgradeWhilePaused(env, tid, [&] {
            const auto feed = env.Source.GetDescription("/Root/src/t1").GetPathDescription().GetTable().GetCdcStreams(0).GetName();
            env.Exec(env.Source, Sprintf("ALTER TABLE `/Root/src/t1` DROP CHANGEFEED `%s`;", feed.c_str()));
        }, Sprintf("(UpdateRow 'SrcStreams s '('('State (Uint8 '%u))))", static_cast<ui32>(TReplication::EStreamState::Creating)));

        auto gate = GateDestinationDescribe(env, "/Root/dst/t1");
        gate.Closed->store(true);
        env.SetCreateStreamLimit(0);
        env.RebootController();

        // The destination describe follows the source walk: held, the source was described without the stream.
        env.WaitFor([&] { return gate.Held->load() > 0; }, "destination describe held");
        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        const auto rid = env.GetReplicationId();
        env.WaitFor([&] {
            const auto row = env.LocalQuery(Sprintf(R"((
                (let s '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
                (return (AsList (SetResult 'R (SelectRow 'SrcStreams s '('State)))))
            ))", rid, tid)).GetValue().GetStruct(0).GetOptional().GetOptional();
            return row.GetStruct(0).GetOptional().GetUint32() == static_cast<ui32>(TReplication::EStreamState::Ready);
        }, "stream ready");
        gate.Open(env);

        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.GetSchemaSync().GetObjectCount() == 1 && desc.GetSchemaSync().ObjectsSize() == 0;
        }, "adopted");
        env.WaitRound();
        const auto desc = env.WaitRound();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (2u, "b"u);)");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["a"]];[[2u];["b"]]])";
        }, "the destination kept");
    }

    // Async indexes the destination lacks are reported whatever the flag says at adoption.
    Y_UNIT_TEST_TWIN(LegacySkippedIndexesComeFromDestination, IndexReplicatedBefore) {
        auto flags = LegacyFlags();
        flags.FeatureFlags.SetEnableAsyncIndexReplication(IndexReplicatedBefore);
        TSchemaSyncEnv env(false, flags, {
            "CREATE TABLE `/Root/src/t1` (key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_async GLOBAL ASYNC ON (value));",
        });
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst/t1"); }, "legacy target");
        const bool dstHasIndex = env.Destination.GetDescription("/Root/dst/t1").GetPathDescription().GetTable().TableIndexesSize() == 1;
        UNIT_ASSERT_VALUES_EQUAL(dstHasIndex, IndexReplicatedBefore);
        env.Destination.GetRuntime().GetAppData().FeatureFlags.SetEnableAsyncIndexReplication(!IndexReplicatedBefore);

        StartCatalog(env);

        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(IsNotReplicated(desc, "/Root/src/t1/by_async"), !IndexReplicatedBefore,
            desc.ShortDebugString());
    }

    // Two legacy replications share an unmarked destination: a source drop of one must not remove it.
    Y_UNIT_TEST(LegacySharedDestinationSurvivesSourceDrop) {
        TSchemaSyncEnv env(false, LegacyFlags(), {CreateT1});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1 && DstExists(env, "/Root/dst/t1"); }, "legacy target");
        const auto rid = env.GetReplicationId();
        env.Source.RunCall([&] {
            UNIT_ASSERT_VALUES_EQUAL(env.Source.MkDir("/Root", "src2"), NMsgBusProxy::MSTATUS_OK);
        });
        env.Exec(env.Source, "CREATE TABLE `/Root/src2/t1` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.CreateLegacyReplication("replication2", "/Root/src2");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src2/t1` (key, value) VALUES (2u, "b"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == R"([[[2u];["b"]]])"; }, "second replication");
        UNIT_ASSERT(!HasOwnerMark(env, "/Root/dst/t1"));

        SetControllerSchemaSync(env, true, rid);
        env.RebootController();
        env.WaitRound();
        auto desc = env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString()); // adopted

        env.Exec(env.Source, "DROP TABLE `/Root/src/t1`;");
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasError() || (desc.TargetsSize() == 0 && desc.GetSchemaSync().GetObjectCount() == 0);
        }, "source drop followed");
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT(DstExists(env, "/Root/dst/t1"));
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src2/t1` (key, value) VALUES (3u, "c"u);)");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/t1") == R"([[[2u];["b"]];[[3u];["c"]]])";
        }, "the other replication still writes");
    }

    // The legacy controller does not follow partitions: adoption must not take the source count as applied.
    // A federated source may list our consumer as shared/<name> with the marker cleared: not proof of a new source.
    Y_UNIT_TEST(LegacyTopicWithUnmarkedPrefixedConsumerKeepsDestination) {
        TSchemaSyncEnv env(false, LegacyTopicFlags(), {"CREATE TOPIC `/Root/src/topic`;"}, "/Root/src", {}, "[::1]");
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitFor([&] { return DstEndOffset(env) == 1u; }, "legacy mirror");
        const auto legacy = TargetIds(env.Describe());
        const auto dstId = env.Destination.GetPathId(DstTopic);

        // No adoption until the decorator is in: the controller boots straight into a round.
        auto closed = std::make_shared<std::atomic<bool>>(true);
        auto failed = std::make_shared<std::atomic<ui32>>(0);
        auto& source = env.Source.GetRuntime();
        source.RegisterService(MakeSchemeCacheID(), source.Register(new TSourceDescribeGate(
            source.GetLocalServiceId(MakeSchemeCacheID()), SrcTopic, closed, failed)));
        StartCatalog(env, true);
        {
            const auto desc = env.Describe();
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 0, desc.ShortDebugString());
            UNIT_ASSERT_GT(failed->load(), 0);
        }
        DecorateController<TUnmarkTopicConsumers>(env);
        closed->store(false);
        UNIT_ASSERT_VALUES_EQUAL(env.Source.MkDir("/Root", "unrelated"), NMsgBusProxy::MSTATUS_OK); // a new version walks

        NKikimrReplication::TEvDescribeReplicationResult desc;
        for (int i = 0; i < 600; ++i) {
            desc = env.Describe();
            if (desc.GetSchemaSync().ObjectsSize() == 1
                && desc.GetSchemaSync().GetObjects(0).GetIssue().Contains("Cannot tell whether the source topic"))
            {
                break;
            }
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_C(desc.GetSchemaSync().ObjectsSize() == 1
            && desc.GetSchemaSync().GetObjects(0).GetIssue().Contains("Cannot tell whether the source topic"), desc.ShortDebugString());
        env.WaitRound();
        env.WaitRound();
        desc = env.Describe();
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT_C(desc.GetSchemaSync().GetObjects(0).GetState() != NKikimrReplication::TSchemaSyncState::OBJECT_STATE_DROPPING,
            desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetPathId(DstTopic), dstId);
        env.WriteTopic(env.Source, SrcTopic, {"b"});
        env.WaitFor([&] { return DstEndOffset(env) == 2u; }, "mirror still running");
    }

    // A source topic re-created during a paused upgrade that the walk cannot describe: listed as not replicated.
    // DONE before adoption keeps it listed: the unadopted legacy mirror may hold the old topic's data only.
    Y_UNIT_TEST(UndescribedRecreatedLegacyTopicStaysListedAtDone) {
        TSchemaSyncEnv env(false, LegacyTopicFlags(), {"CREATE TOPIC `/Root/src/topic`;"}, "/Root/src", {}, "[::1]");
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitFor([&] { return DstEndOffset(env) == 1u; }, "legacy mirror");
        const auto legacy = TargetIds(env.Describe());

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        env.Exec(env.Source, "DROP TOPIC `/Root/src/topic`;");
        env.Exec(env.Source, "CREATE TOPIC `/Root/src/topic`;");

        auto closed = std::make_shared<std::atomic<bool>>(true);
        auto failed = std::make_shared<std::atomic<ui32>>(0);
        auto& source = env.Source.GetRuntime();
        source.RegisterService(MakeSchemeCacheID(), source.Register(new TSourceDescribeGate(
            source.GetLocalServiceId(MakeSchemeCacheID()), SrcTopic, closed, failed)));
        // Paused: only the initial round runs.
        SetControllerSchemaSync(env, true, 0, true);
        env.RebootController();
        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetSchemaSync().GetInitialRoundDone();
        }, "initial round");
        UNIT_ASSERT_GT(failed->load(), 0);
        UNIT_ASSERT_C(IsNotReplicated(desc, SrcTopic), desc.ShortDebugString());
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString());

        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");
        desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 1, desc.ShortDebugString());
        const auto& object = desc.GetSchemaSync().GetObjects(0);
        UNIT_ASSERT_VALUES_EQUAL_C(object.GetSrcPath(), SrcTopic, desc.ShortDebugString());
        UNIT_ASSERT_STRING_CONTAINS_C(object.GetIssue(), "DONE before its legacy target was adopted", desc.ShortDebugString());
        UNIT_ASSERT_STRING_CONTAINS_C(object.GetIssue(), "Cannot describe topic", desc.ShortDebugString());
    }

    // A source split before the first walk: the legacy mirror is adopted and PQ keeps replaying splits.
    Y_UNIT_TEST(LegacyTopicSplitBeforeAdoptionIsFollowed) {
        auto flags = LegacyTopicFlags();
        flags.FeatureFlags.SetEnableTopicSchemaReplication(true);
        TSchemaSyncEnv env(false, flags, {"CREATE TOPIC `/Root/src/topic`;"}, "/Root/src", {}, "[::1]");
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitFor([&] { return DstEndOffset(env) == 1u; }, "legacy mirror");
        const auto legacy = TargetIds(env.Describe());
        const auto dstId = env.Destination.GetPathId(DstTopic);
        SplitSrcPartition(env, 0);

        StartCatalog(env, true);
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetObjectCount() == 1; }, "adopted");
        env.WriteTopic(env.Source, SrcTopic, {"child"}, 1);
        env.WaitFor([&] { return DstEndOffset(env, 1) == 1u; }, "child partition mirrored");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString()); // adopted
        UNIT_ASSERT_C(!HasTargetIssue(desc, SrcTopic, ""), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetPathId(DstTopic), dstId);
    }

    // Without split replay the poller still describes the legacy topic, so adoption reports why it cannot be followed.
    Y_UNIT_TEST(LegacyTopicSplitWithoutReplayReportsIssue) {
        auto flags = LegacyTopicFlags();
        flags.FeatureFlags.SetEnableMirroredTopicSplitMerge(false);
        TSchemaSyncEnv env(false, flags, {"CREATE TOPIC `/Root/src/topic`;"}, "/Root/src", {}, "[::1]");
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitFor([&] { return DstEndOffset(env) == 1u; }, "legacy mirror");
        const auto legacy = TargetIds(env.Describe());
        const auto dstId = env.Destination.GetPathId(DstTopic);
        SplitSrcPartition(env, 0);

        StartCatalog(env, true);
        env.WaitFor([&] { return HasTargetIssue(env.Describe(), SrcTopic, "split replay is disabled"); }, "split issue");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString()); // adopted
        UNIT_ASSERT_C(HasTargetIssue(desc, SrcTopic, "Source topic cannot be followed"), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetPathId(DstTopic), dstId);
    }

    Y_UNIT_TEST(LegacyTopicPartitionGrowthFollowedOnAdoption) {
        TSchemaSyncEnv env(false, LegacyTopicFlags(), {"CREATE TOPIC `/Root/src/topic`;"}, "/Root/src", {}, "[::1]");
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitFor([&] { return DstEndOffset(env) == 1u; }, "legacy mirror");
        const auto legacy = TargetIds(env.Describe());
        env.AlterTopic(env.Source, SrcTopic, NYdb::NTopic::TAlterTopicSettings().AlterPartitioningSettings(3, 3));
        UNIT_ASSERT_VALUES_EQUAL(DstPartitions(env), 1);

        StartCatalog(env, true);
        env.WaitFor([&] { return DstPartitions(env) == 3; }, "destination partitions");
        env.WriteTopic(env.Source, SrcTopic, {"p2-a"}, 2);
        env.WaitFor([&] { return DstEndOffset(env, 2) == 1u; }, "new partition mirrored");
        UNIT_ASSERT_VALUES_EQUAL(env.ReadTopic(env.Destination, DstTopic, 1, 2), (TVector<TString>{"p2-a"}));
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
    }

    // EnableTopicReplication off stops new topic mirrors only: a running legacy mirror is still adopted and followed.
    Y_UNIT_TEST(LegacyTopicAdoptedWithTopicReplicationDisabled) {
        TSchemaSyncEnv env(false, LegacyTopicFlags(), {"CREATE TOPIC `/Root/src/topic`;"}, "/Root/src", {}, "[::1]");
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitFor([&] { return DstEndOffset(env) == 1u; }, "legacy mirror");
        const auto legacy = TargetIds(env.Describe());
        env.AlterTopic(env.Source, SrcTopic, NYdb::NTopic::TAlterTopicSettings().AlterPartitioningSettings(3, 3));
        UNIT_ASSERT_VALUES_EQUAL(DstPartitions(env), 1);

        env.Destination.GetRuntime().GetAppData().FeatureFlags.SetEnableTopicReplication(false);
        StartCatalog(env, true);
        env.WaitFor([&] { return DstPartitions(env) == 3; }, "destination partitions");
        env.WriteTopic(env.Source, SrcTopic, {"p2-a"}, 2);
        env.WaitFor([&] { return DstEndOffset(env, 2) == 1u; }, "new partition mirrored");
        UNIT_ASSERT_VALUES_EQUAL(env.ReadTopic(env.Destination, DstTopic, 1, 2), (TVector<TString>{"p2-a"}));
        env.Exec(env.Source, "CREATE TOPIC `/Root/src/fresh`;");
        env.WaitRound();
        const auto desc = env.WaitRound();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetObjectCount(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString()); // adopted
        UNIT_ASSERT(!DstExists(env, "/Root/dst/fresh"));
    }

    // A first walk that leaves a table undescribed is not the discovery: rounds go on while paused and it joins.
    Y_UNIT_TEST(PartialFirstWalkKeepsDiscoveryWhilePaused) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src/d");
        PauseBeforeFirstRound(env);

        auto& runtime = env.Source.GetRuntime();
        auto armed = std::make_shared<std::atomic<bool>>(true);
        const auto proxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TDescribeGate(proxy, "/Root/src/d/t2", armed)));
        env.Exec(env.Source, CreateDir);
        env.WaitFor([&] {
            return env.Describe().GetSchemaSync().GetRoundIssue().Contains("Cannot describe /Root/src/d/t2");
        }, "partial round", TDuration::Seconds(120));

        armed->store(false);
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 1 && desc.GetSchemaSync().GetInitialRoundDone();
        }, "table joined while paused", TDuration::Seconds(120));
        const auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasPaused(), desc.ShortDebugString());
        UNIT_ASSERT_C(!desc.GetSchemaSync().HasRoundIssue(), desc.ShortDebugString());
    }

    // An adopted legacy topic may read through the consumer every legacy replication shares: it proves no source.
    Y_UNIT_TEST(UpgradedCatalogDefersOnSharedTopicConsumer) {
        TSchemaSyncEnv env(false, LegacyTopicFlags(), {"CREATE TOPIC `/Root/src/topic`;"}, "/Root/src", {}, "[::1]");
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitFor([&] { return DstEndOffset(env) == 1u; }, "legacy mirror");
        auto desc = env.Describe();
        const auto legacy = TargetIds(desc);
        UNIT_ASSERT_VALUES_EQUAL(legacy.size(), 1);
        const TString stream = desc.GetTargets(0).GetSrcStreamName();
        UNIT_ASSERT(stream);

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        env.Exec(env.Source, "ALTER TOPIC `/Root/src/topic` ADD CONSUMER replicationConsumer;");
        env.Exec(env.Source, TStringBuilder() << "ALTER TOPIC `/Root/src/topic` DROP CONSUMER `" << stream << "`;");
        const auto rid = env.GetReplicationId();
        const auto tid = *legacy.begin();
        env.LocalQuery(Sprintf(R"((
            (let r '('('Id (Uint64 '%lu))))
            (let s '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
            (return (AsList
                (UpdateRow 'Replications r '('('State (Uint8 '%u)) '('DesiredState (Uint8 '%u))))
                (UpdateRow 'SrcStreams s '('('ConsumerName (Utf8 '"replicationConsumer"))))))
        ))", rid, rid, tid, static_cast<ui32>(TReplication::EState::Ready), static_cast<ui32>(TReplication::EState::Ready)));
        StartCatalog(env, true);
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetObjectCount() == 1 && StoredDatabaseIdentity(env); },
            "adopted with an identity");

        // Paused, nothing polls: the catalog loses its identities as one from before identities were stored.
        NKikimrSchemeOp::TReplicationDescription resume;
        resume.MutableState()->MutableStandBy();
        // The scheme shard still holds the first pause.
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(resume), NKikimrScheme::StatusAccepted);
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused again");
        for (int attempt = 0; attempt < 10 && (attempt == 0 || StoredDatabaseIdentity(env)); ++attempt) {
            SetStoredDatabaseIdentity(env, ""); // a round in flight before the pause may write it back
            ClearStoredRootIdentities(env);
            env.RebootController();
            Sleep(TDuration::Seconds(2));
        }
        UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
        UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), "");

        // Another database may hold a topic with the same TxId and consumer: the original source is not told apart.
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(resume), NKikimrScheme::StatusAccepted);
        const TString issue = "Source identity not adopted: no replicated object was verified at the source"
            " (/Root/src/topic reads through the shared consumer replicationConsumer)";
        env.WaitFor([&] {
            UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
            return env.Describe().GetSchemaSync().GetRoundIssue().Contains(issue);
        }, issue);
        for (int i = 0; i < 5; ++i) {
            Sleep(TDuration::Seconds(1));
            desc = env.Describe();
            UNIT_ASSERT_STRING_CONTAINS_C(desc.GetSchemaSync().GetRoundIssue(), issue, desc.ShortDebugString());
            UNIT_ASSERT_C(TargetIds(desc) == legacy, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString()); // still adopted
            UNIT_ASSERT_VALUES_EQUAL(StoredDatabaseIdentity(env), "");
            UNIT_ASSERT_VALUES_EQUAL(StoredRootIdentities(env), "");
        }
    }
}

Y_UNIT_TEST_SUITE(SchemaSyncClock) {
    const TInstant Now = TInstant::Seconds(1'000'000);

    Y_UNIT_TEST(IntervalDueSurvivesClockSteps) {
        const auto interval = TDuration::Seconds(60);
        UNIT_ASSERT(!IsIntervalDue(Now - TDuration::Seconds(30), Now, interval));
        UNIT_ASSERT(IsIntervalDue(Now - interval, Now, interval));
        UNIT_ASSERT(IsIntervalDue(TInstant::Zero(), Now, interval));
        // The clock stepped back after the last walk.
        UNIT_ASSERT(IsIntervalDue(Now + TDuration::Hours(1), Now, interval));
        UNIT_ASSERT(IsIntervalDue(Now + TDuration::Days(1), Now, interval));
    }

    Y_UNIT_TEST(BlockedRetryDueSurvivesClockSteps) {
        TSchemaObject object;
        object.State = ESchemaObjectState::Blocked;
        object.RetryDelay = TDuration::Seconds(30);
        object.RetryAfter = Now + TDuration::Seconds(20);
        UNIT_ASSERT(!IsBlockedRetryDue(object, Now));
        object.RetryAfter = Now + object.RetryDelay;
        UNIT_ASSERT(!IsBlockedRetryDue(object, Now));
        object.RetryAfter = Now;
        UNIT_ASSERT(IsBlockedRetryDue(object, Now));
        // The clock stepped back after the object was blocked.
        object.RetryAfter = Now + TDuration::Days(1);
        UNIT_ASSERT(IsBlockedRetryDue(object, Now));
        // A row written before the delay was persisted.
        object.RetryAfter = TInstant::Zero();
        object.RetryDelay = TDuration::Zero();
        UNIT_ASSERT(IsBlockedRetryDue(object, Now));
    }
}

}
