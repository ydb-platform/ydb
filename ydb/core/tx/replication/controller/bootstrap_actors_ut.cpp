#include "bootstrap_marker.h"
#include "bootstrap_storage.h"
#include "bootstrapper.h"
#include "private_events.h"
#include "replication.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_import.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/aws_init/aws.h>
#include <ydb/public/api/protos/ydb_export.pb.h>
#include <ydb/public/api/protos/ydb_import.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/operation_id/operation_id.h>
#include <ydb/public/sdk/cpp/src/library/operation_id/protos/operation_id.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/generic/size_literals.h>
#include <util/string/builder.h>
#include <util/string/printf.h>

namespace NKikimr::NReplication::NController {

namespace {

using EPhase = TReplication::EBootstrapPhase;
using namespace NSchemeShard;

constexpr ui64 SchemeShardId = 72057594046678944;
constexpr ui64 ReplicationId = 1;
const TPathId PathId(SchemeShardId, 2);

TBootstrapStorage TestStorage(ui16 port = 1) {
    TBootstrapStorage storage;
    storage.Endpoint = Sprintf("localhost:%u", port);
    storage.Bucket = "bucket";
    storage.UseHttps = false;
    storage.AccessKeyId = "key";
    storage.SecretAccessKey = "secret";
    return storage;
}

// Stands in for the tx proxy, the pipe cache, the ydb proxy and the controller.
struct TActorEnv {
    TTestBasicRuntime Runtime;
    TActorId Parent;
    TActorId TxProxy;
    TActorId PipeCache;
    TActorId YdbProxy;
    ui64 NextTxId = 100;

    TActorEnv() {
        Runtime.Initialize(TAppPrepare().Unwrap());
        Runtime.SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NActors::NLog::PRI_DEBUG);
        Parent = Runtime.AllocateEdgeActor();
        TxProxy = Runtime.AllocateEdgeActor();
        PipeCache = Runtime.AllocateEdgeActor();
        YdbProxy = Runtime.AllocateEdgeActor();
        Runtime.RegisterService(MakeTxProxyID(), TxProxy);
        // Retries are scheduled, by the actors under test and by their children alike.
        Runtime.SetRegistrationObserverFunc([](TTestActorRuntimeBase& runtime, const TActorId&, const TActorId& actor) {
            runtime.EnableScheduleForActor(actor);
        });
    }

    template <typename TEv>
    typename TEv::TPtr Grab(const TActorId& edge, TDuration timeout) {
        try {
            return Runtime.GrabEdgeEvent<TEv>(edge, timeout);
        } catch (const NActors::TEmptyEventQueueException&) {
            return nullptr;
        }
    }

    // Replies go to whoever sent the last request: the actor under test or a child of it.
    TActorId LastSender;

    void AllocateTxId(const TActorId&) {
        LastSender = Runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(TxProxy)->Sender;
        NTxProxy::TTxProxyServices services;
        services.LeaderPipeCache = PipeCache;
        Runtime.Send(LastSender, TxProxy, new TEvTxUserProxy::TEvAllocateTxIdResult(NextTxId++, services, {}));
    }

    template <typename TEv>
    THolder<TEv> ExpectForward() {
        auto ev = Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(PipeCache);
        LastSender = ev->Sender;
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->TabletId, SchemeShardId);
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Ev->Type(), TEv::EventType);
        return THolder<TEv>(static_cast<TEv*>(ev->Get()->Ev.Release()));
    }

    template <typename TEv>
    THolder<TEv> AllocateAndForward(const TActorId& actor) {
        AllocateTxId(actor);
        return ExpectForward<TEv>();
    }

    template <typename TEv>
    auto ExpectProxy() {
        auto ev = Runtime.GrabEdgeEvent<TEv>(YdbProxy);
        LastSender = ev->Sender;
        return ev;
    }

    void ReplyPipe(IEventBase* ev) {
        Runtime.Send(LastSender, PipeCache, ev);
    }

    void DeliveryProblem(const TActorId&) {
        Runtime.Send(LastSender, PipeCache, new TEvPipeCache::TEvDeliveryProblem(SchemeShardId, false));
    }

    template <typename TEv>
    void ReplyImport(const TActorId&, Ydb::StatusIds::StatusCode status) {
        auto ev = MakeHolder<TEv>(0);
        ev->Record.MutableResponse()->SetStatus(status);
        Runtime.Send(LastSender, PipeCache, ev.Release());
    }

    // The import is created as the replication's owner, learned from SchemeShard first.
    void DescribeOwner(const TActorId& actor, const TString& owner = "owner@builtin") {
        AllocateAndForward<TEvSchemeShard::TEvDescribeScheme>(actor);
        auto result = MakeHolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder>("/Root/replication", PathId);
        result->Record.SetStatus(NKikimrScheme::StatusSuccess);
        result->Record.MutablePathDescription()->MutableSelf()->SetOwner(owner);
        ReplyPipe(result.Release());
    }

    void ReplyProxy(const TActorId&, IEventBase* ev) {
        Runtime.Send(LastSender, YdbProxy, ev);
    }

    TEvPrivate::TEvBootstrapReleased::TPtr ExpectReleased(TDuration timeout = TDuration::Minutes(1)) {
        return Grab<TEvPrivate::TEvBootstrapReleased>(Parent, timeout);
    }

    TEvPrivate::TEvBootstrapProgress::TPtr ExpectProgress(TDuration timeout = TDuration::Minutes(1)) {
        return Grab<TEvPrivate::TEvBootstrapProgress>(Parent, timeout);
    }

    TActorId Releaser(ui64 exportId, ui64 importId, const TBootstrapReleaseSettings& settings) {
        return Runtime.Register(CreateBootstrapReleaser(Parent, YdbProxy, ReplicationId, SchemeShardId,
            "/Root", exportId, importId, settings));
    }

    TActorId Bootstrapper(EPhase phase, ui64 exportId, ui64 importId, const TBootstrapStorage& storage = TestStorage(),
            TVector<TBootstrapItem> items = {{1, "/Root/source", "/Root/replica"}}, bool includeIndexData = false)
    {
        TReplication::TBootstrap bootstrap;
        bootstrap.Phase = phase;
        bootstrap.Id = "bootstrap-id";
        bootstrap.Attempt = 1;
        bootstrap.Prefix = exportId ? "seed/bootstrap-id/attempt-1" : "";
        bootstrap.ExportId = exportId;
        bootstrap.ImportId = importId;
        return Runtime.Register(CreateBootstrapper(Parent, YdbProxy, ReplicationId, PathId, SchemeShardId,
            "/Root", bootstrap, storage, "seed", std::move(items), includeIndexData));
    }

};

// What SchemeShard returns for a create, including one that found an import with the same uid.
THolder<TEvImport::TEvCreateImportResponse> ImportCreated(const TEvImport::TEvCreateImportRequest& request, ui64 id) {
    auto response = MakeHolder<TEvImport::TEvCreateImportResponse>(0);
    auto& entry = *response->Record.MutableResponse()->MutableEntry();
    entry.SetStatus(Ydb::StatusIds::SUCCESS);
    entry.SetId(id);
    entry.SetUserSID(request.Record.GetUserSID());
    *entry.MutableImportFromS3Settings() = request.Record.GetRequest().GetImportFromS3Settings();
    return response;
}

NYdb::TStatus Status(NYdb::EStatus status) {
    return NYdb::TStatus(status, NYdb::NIssue::TIssues());
}

TString ExportOperationId(ui64 id) {
    Ydb::TOperationId proto;
    proto.SetKind(Ydb::TOperationId::EXPORT);
    NKikimr::NOperationId::AddOptionalValue(proto, "id", ToString(id));
    NKikimr::NOperationId::AddOptionalValue(proto, "kind", "s3");
    return NKikimr::NOperationId::ProtoToString(proto);
}

TEvYdbProxy::TEvGetExportToS3OperationResponse* ExportOperation(ui64 id, NYdb::EStatus status, bool ready,
        Ydb::Export::ExportProgress::Progress progress = Ydb::Export::ExportProgress::PROGRESS_TRANSFER_DATA)
{
    Ydb::Operations::Operation operation;
    operation.set_id(ExportOperationId(id));
    operation.set_ready(ready);
    operation.set_status(static_cast<Ydb::StatusIds::StatusCode>(status));
    Ydb::Export::ExportToS3Metadata metadata;
    metadata.set_progress(progress);
    operation.mutable_metadata()->PackFrom(metadata);
    return new TEvYdbProxy::TEvGetExportToS3OperationResponse(Status(status), std::move(operation));
}

// Drives a replication as the controller does, applying the releases it reports.
class TReplicationHost: public TActorBootstrapped<TReplicationHost> {
public:
    explicit TReplicationHost(TReplication::TPtr replication, const TActorId& edge)
        : Replication(std::move(replication))
        , Edge(edge)
    {
    }

    void Bootstrap(const TActorContext& ctx) {
        Become(&TThis::StateWork);
        Replication->Progress(ctx);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvPrivate::TEvBootstrapReleased, Handle);
            HFunc(TEvPrivate::TEvDropReplication, Handle);
        }
    }

private:
    void Handle(TEvPrivate::TEvBootstrapReleased::TPtr& ev, const TActorContext& ctx) {
        const auto& msg = *ev->Get();
        Replication->ResetBootstrapReleaser();
        Replication->MutableBootstrap().Released = !msg.Error;
        Send(Edge, new TEvPrivate::TEvBootstrapReleased(msg.ReplicationId, msg.ExportId, msg.ImportId, msg.Error));
        Replication->Progress(ctx);
    }

    void Handle(TEvPrivate::TEvDropReplication::TPtr& ev, const TActorContext&) {
        Send(Edge, new TEvPrivate::TEvDropReplication(ev->Get()->ReplicationId));
    }

    TReplication::TPtr Replication;
    const TActorId Edge;
};

// A source whose credentials are inline, or only named by a secret that must be resolved first.
TReplication::TPtr AutoImportReplication(bool inlineToken, TReplication::EState state, EPhase phase,
        ui64 exportId, ui64 importId)
{
    NKikimrReplication::TReplicationConfig config;
    auto& params = *config.MutableSrcConnectionParams();
    params.SetEndpoint("localhost:1");
    params.SetDatabase("/Root");
    if (inlineToken) {
        params.MutableOAuthToken()->SetToken("root@builtin");
    } else {
        params.MutableOAuthToken()->SetTokenSecretName("/Root/token");
    }
    config.SetBootstrap(NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_AUTO_IMPORT);
    auto replication = MakeIntrusive<TReplication>(ReplicationId, PathId, config, "/Root");
    replication->SetState(state);
    auto& bootstrap = replication->MutableBootstrap();
    bootstrap.Phase = phase;
    bootstrap.Id = "bootstrap-id";
    bootstrap.Attempt = 1;
    bootstrap.ExportId = exportId;
    bootstrap.ImportId = importId;
    return replication;
}

void ExpectLocalImportReleased(TActorEnv& env) {
    env.AllocateAndForward<TEvImport::TEvCancelImportRequest>({});
    env.ReplyImport<TEvImport::TEvCancelImportResponse>({}, Ydb::StatusIds::SUCCESS);
    env.AllocateAndForward<TEvImport::TEvForgetImportRequest>({});
    env.ReplyImport<TEvImport::TEvForgetImportResponse>({}, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(BootstrapReleaser) {
    Y_UNIT_TEST(RetriesUndeliveredImportRequest) {
        TActorEnv env;
        const auto actor = env.Releaser(0, 7, {.Cancel = true});
        env.AllocateAndForward<TEvImport::TEvCancelImportRequest>(actor);
        env.DeliveryProblem(actor);
        // Resent, not dropped: the cancel must still reach SchemeShard.
        env.AllocateAndForward<TEvImport::TEvCancelImportRequest>(actor);
        env.ReplyImport<TEvImport::TEvCancelImportResponse>(actor, Ydb::StatusIds::SUCCESS);
        env.AllocateAndForward<TEvImport::TEvForgetImportRequest>(actor);
        env.ReplyImport<TEvImport::TEvForgetImportResponse>(actor, Ydb::StatusIds::SUCCESS);
        const auto released = env.ExpectReleased();
        UNIT_ASSERT_VALUES_EQUAL(released->Get()->ImportId, 7);
        UNIT_ASSERT(!released->Get()->Error);
    }

    // A running import is waited for as long as it takes; removing targets under it would race it.
    Y_UNIT_TEST(WaitsForRunningImport) {
        TActorEnv env;
        const auto actor = env.Releaser(0, 7, {.Cancel = true});
        env.AllocateAndForward<TEvImport::TEvCancelImportRequest>(actor);
        env.ReplyImport<TEvImport::TEvCancelImportResponse>(actor, Ydb::StatusIds::SUCCESS);
        for (int i = 0; i < 70; ++i) {
            env.AllocateAndForward<TEvImport::TEvForgetImportRequest>(actor);
            env.ReplyImport<TEvImport::TEvForgetImportResponse>(actor, Ydb::StatusIds::PRECONDITION_FAILED);
        }
        env.AllocateAndForward<TEvImport::TEvForgetImportRequest>(actor);
        env.ReplyImport<TEvImport::TEvForgetImportResponse>(actor, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
    }

    // After a restart the operations may already be gone; that is released, not something to wait on.
    Y_UNIT_TEST(NotFoundIsReleased) {
        TActorEnv env;
        const auto actor = env.Releaser(5, 7, {.Cancel = true});
        env.AllocateAndForward<TEvImport::TEvCancelImportRequest>(actor);
        env.ReplyImport<TEvImport::TEvCancelImportResponse>(actor, Ydb::StatusIds::NOT_FOUND);
        env.ExpectProxy<TEvYdbProxy::TEvCancelOperationRequest>();
        env.ReplyProxy(actor, new TEvYdbProxy::TEvCancelOperationResponse(Status(NYdb::EStatus::NOT_FOUND)));
        const auto released = env.ExpectReleased(TDuration::Seconds(1));
        UNIT_ASSERT(released);
        UNIT_ASSERT_VALUES_EQUAL(released->Get()->ExportId, 5);
        UNIT_ASSERT(!released->Get()->Error);
    }

    // A failed forget leaves the keys on the source, so it is retried rather than reported released.
    Y_UNIT_TEST(RetriesExportForget) {
        TActorEnv env;
        const auto actor = env.Releaser(5, 0, {});
        for (int i = 0; i < 3; ++i) {
            env.ExpectProxy<TEvYdbProxy::TEvForgetOperationRequest>();
            env.ReplyProxy(actor, new TEvYdbProxy::TEvForgetOperationResponse(Status(NYdb::EStatus::UNAVAILABLE)));
        }
        env.ExpectProxy<TEvYdbProxy::TEvForgetOperationRequest>();
        env.ReplyProxy(actor, new TEvYdbProxy::TEvForgetOperationResponse(Status(NYdb::EStatus::SUCCESS)));
        UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
    }

    Y_UNIT_TEST(BoundedAttemptsReportError) {
        TActorEnv env;
        const auto actor = env.Releaser(5, 0, {.MaxAttempts = 3});
        for (int i = 0; i < 3; ++i) {
            env.ExpectProxy<TEvYdbProxy::TEvForgetOperationRequest>();
            env.ReplyProxy(actor, new TEvYdbProxy::TEvForgetOperationResponse(Status(NYdb::EStatus::UNAUTHORIZED)));
        }
        const auto released = env.ExpectReleased();
        UNIT_ASSERT_STRING_CONTAINS(released->Get()->Error, "forget export");
    }

    // FORCE gives up only on the source: the local import is still waited out before targets go.
    Y_UNIT_TEST(AbandonDoesNotWait) {
        TActorEnv env;
        const auto actor = env.Releaser(5, 7, {.Cancel = true, .Abandon = true});
        env.AllocateAndForward<TEvImport::TEvCancelImportRequest>(actor);
        env.ReplyImport<TEvImport::TEvCancelImportResponse>(actor, Ydb::StatusIds::SUCCESS);
        env.AllocateAndForward<TEvImport::TEvForgetImportRequest>(actor);
        env.ReplyImport<TEvImport::TEvForgetImportResponse>(actor, Ydb::StatusIds::PRECONDITION_FAILED);
        env.AllocateAndForward<TEvImport::TEvForgetImportRequest>(actor);
        env.ReplyImport<TEvImport::TEvForgetImportResponse>(actor, Ydb::StatusIds::SUCCESS);
        env.ExpectProxy<TEvYdbProxy::TEvCancelOperationRequest>();
        env.ReplyProxy(actor, new TEvYdbProxy::TEvCancelOperationResponse(Status(NYdb::EStatus::SUCCESS)));
        env.ExpectProxy<TEvYdbProxy::TEvForgetOperationRequest>();
        env.ReplyProxy(actor, new TEvYdbProxy::TEvForgetOperationResponse(Status(NYdb::EStatus::PRECONDITION_FAILED)));
        UNIT_ASSERT(env.ExpectReleased(TDuration::Seconds(1)));
    }
}

Y_UNIT_TEST_SUITE(Bootstrapper) {
    Y_UNIT_TEST(ExportCarriesUid) {
        TActorEnv env;
        env.Bootstrapper(EPhase::Preparing, 0, 0);
        const auto request = env.ExpectProxy<TEvYdbProxy::TEvExportToS3Request>();
        const auto& settings = std::get<0>(request->Get()->GetArgs());
        UNIT_ASSERT_VALUES_EQUAL(settings.Labels_.at("uid"), "asyncrepl/bootstrap-id/attempt-1");
        UNIT_ASSERT_VALUES_EQUAL(settings.Item_.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.Item_[0].Dst, "seed/bootstrap-id/attempt-1/1");
    }

    // Vector, fulltext and json impl tables attach only if restored, so their data is exported and imported.
    Y_UNIT_TEST(IndexDataIsRestored) {
        {
            TActorEnv env;
            env.Bootstrapper(EPhase::Preparing, 0, 0, TestStorage(), {{1, "/Root/source", "/Root/replica"}}, true);
            UNIT_ASSERT_STRING_CONTAINS(env.ExpectProgress()->Get()->Error, "EnableIndexMaterialization");
        }
        {
            TActorEnv env;
            env.Runtime.GetAppData().FeatureFlags.SetEnableIndexMaterialization(true);
            env.Bootstrapper(EPhase::Preparing, 0, 0, TestStorage(), {{1, "/Root/source", "/Root/replica"}}, true);
            const auto request = env.ExpectProxy<TEvYdbProxy::TEvExportToS3Request>();
            UNIT_ASSERT(std::get<0>(request->Get()->GetArgs()).IncludeIndexData_);
        }
        {
            TActorEnv env;
            env.Runtime.GetAppData().FeatureFlags.SetEnableIndexMaterialization(true);
            const auto actor = env.Bootstrapper(EPhase::Importing, 5, 0, TestStorage(),
                {{1, "/Root/source", "/Root/replica"}}, true);
            env.DescribeOwner(actor);
            const auto request = env.AllocateAndForward<TEvImport::TEvCreateImportRequest>(actor);
            UNIT_ASSERT_EQUAL(request->Record.GetRequest().GetImportFromS3Settings().index_population_mode(),
                Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT);
        }
        {
            TActorEnv env;
            const auto actor = env.Bootstrapper(EPhase::Importing, 5, 0);
            env.DescribeOwner(actor);
            const auto request = env.AllocateAndForward<TEvImport::TEvCreateImportRequest>(actor);
            UNIT_ASSERT_EQUAL(request->Record.GetRequest().GetImportFromS3Settings().index_population_mode(),
                Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_BUILD);
        }
    }

    // Replicas are owned like the ones the destination creator makes; the source's ACL is not applied.
    Y_UNIT_TEST(ImportRunsAsReplicationOwner) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::Importing, 5, 0);
        env.DescribeOwner(actor, "alice@builtin");
        const auto request = env.AllocateAndForward<TEvImport::TEvCreateImportRequest>(actor);
        UNIT_ASSERT_VALUES_EQUAL(request->Record.GetUserSID(), "alice@builtin");
        UNIT_ASSERT(request->Record.GetRequest().GetImportFromS3Settings().no_acl());
    }

    // An import someone else created with this attempt's uid is not adopted.
    Y_UNIT_TEST(ForeignImportWithSameUidFails) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::Importing, 5, 0);
        env.DescribeOwner(actor);
        const auto request = env.AllocateAndForward<TEvImport::TEvCreateImportRequest>(actor);
        auto response = ImportCreated(*request, 9);
        response->Record.MutableResponse()->MutableEntry()->MutableImportFromS3Settings()->mutable_items(0)
            ->set_destination_path("/Root/other");
        env.ReplyPipe(response.Release());
        env.ExpectProxy<TEvYdbProxy::TEvCancelOperationRequest>();
        env.ReplyProxy(actor, new TEvYdbProxy::TEvCancelOperationResponse(Status(NYdb::EStatus::NOT_FOUND)));
        const auto progress = env.ExpectProgress();
        UNIT_ASSERT_STRING_CONTAINS(progress->Get()->Error, "was not created by this replication");
        UNIT_ASSERT_VALUES_EQUAL(progress->Get()->ImportId, 0);
    }

    // Topics need no snapshot: with no table the bootstrap goes straight to the hand-over.
    Y_UNIT_TEST(OnlyTopicsHandOverAtOnce) {
        TActorEnv env;
        env.Bootstrapper(EPhase::Preparing, 0, 0, TestStorage(), {});
        const auto progress = env.ExpectProgress();
        UNIT_ASSERT(!progress->Get()->Error);
        UNIT_ASSERT_EQUAL(progress->Get()->Phase, EPhase::HandingOver);
    }

    // A drop must learn an export that a failed call may still have created; the uid makes the retry safe.
    Y_UNIT_TEST(StopRetriesTransientExportCreate) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::Preparing, 0, 0);
        env.ExpectProxy<TEvYdbProxy::TEvExportToS3Request>();
        env.Runtime.Send(actor, env.Parent, new TEvPrivate::TEvStopBootstrap());
        env.ReplyProxy(actor, new TEvYdbProxy::TEvExportToS3Response(Status(NYdb::EStatus::TIMEOUT), Ydb::Operations::Operation()));
        env.ExpectProxy<TEvYdbProxy::TEvExportToS3Request>();
        Ydb::Operations::Operation operation;
        operation.set_id(ExportOperationId(42));
        operation.set_status(Ydb::StatusIds::SUCCESS);
        env.ReplyProxy(actor, new TEvYdbProxy::TEvExportToS3Response(Status(NYdb::EStatus::SUCCESS), std::move(operation)));
        const auto progress = env.ExpectProgress();
        UNIT_ASSERT_VALUES_EQUAL(progress->Get()->ExportId, 42);
    }

    Y_UNIT_TEST(StopResendsUndeliveredImportCreate) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::Importing, 5, 0);
        env.DescribeOwner(actor);
        env.AllocateAndForward<TEvImport::TEvCreateImportRequest>(actor);
        env.Runtime.Send(actor, env.Parent, new TEvPrivate::TEvStopBootstrap());
        env.DeliveryProblem(actor);
        const auto request = env.AllocateAndForward<TEvImport::TEvCreateImportRequest>(actor);
        env.ReplyPipe(ImportCreated(*request, 9).Release());
        const auto progress = env.ExpectProgress();
        UNIT_ASSERT_VALUES_EQUAL(progress->Get()->ImportId, 9);
    }

    // Accepted is not applied: the phase stays HandingOver until the STANDBY reaches the controller.
    Y_UNIT_TEST(HandOverWaitsForTheAlter) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::HandingOver, 0, 0);
        env.AllocateAndForward<TEvSchemeShard::TEvModifySchemeTransaction>(actor);
        env.ReplyPipe(new TEvSchemeShard::TEvModifySchemeTransactionResult(
            NKikimrScheme::StatusAccepted, 100, SchemeShardId, ""));
        env.ExpectForward<TEvSchemeShard::TEvNotifyTxCompletion>();
        UNIT_ASSERT(!env.ExpectProgress(TDuration::Seconds(30)));
        env.ReplyPipe(new TEvSchemeShard::TEvNotifyTxCompletionResult(100));
        UNIT_ASSERT_STRING_CONTAINS(env.ExpectProgress()->Get()->Error, "STANDBY");
    }

    Y_UNIT_TEST(RetriesUndeliveredPoll) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::Importing, 5, 7);
        env.AllocateAndForward<TEvImport::TEvGetImportRequest>(actor);
        env.DeliveryProblem(actor);
        // The pipe cache is already known, so the retry goes straight to SchemeShard.
        env.ExpectForward<TEvImport::TEvGetImportRequest>();
        auto response = MakeHolder<TEvImport::TEvGetImportResponse>();
        auto& entry = *response->Record.MutableResponse()->MutableEntry();
        entry.SetStatus(Ydb::StatusIds::SUCCESS);
        entry.SetProgress(Ydb::Import::ImportProgress_Progress_PROGRESS_DONE);
        env.ReplyPipe(response.Release());
        const auto progress = env.ExpectProgress();
        UNIT_ASSERT(!progress->Get()->Error);
        UNIT_ASSERT_EQUAL(progress->Get()->Phase, EPhase::HandingOver);
    }

    Y_UNIT_TEST(TransientImportPollIsRetried) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::Importing, 5, 7);
        env.AllocateAndForward<TEvImport::TEvGetImportRequest>(actor);
        auto response = MakeHolder<TEvImport::TEvGetImportResponse>();
        response->Record.MutableResponse()->MutableEntry()->SetStatus(Ydb::StatusIds::UNAVAILABLE);
        env.ReplyPipe(response.Release());
        env.ExpectForward<TEvImport::TEvGetImportRequest>();
        UNIT_ASSERT(!env.ExpectProgress(TDuration::Seconds(30)));
    }

    // CANCELLED is how a failed export reports itself, so it is terminal, never retried.
    Y_UNIT_TEST(CancelledExportFails) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::Exporting, 5, 0);
        env.ExpectProxy<TEvYdbProxy::TEvGetExportToS3OperationRequest>();
        // A transport error is the call failing, not the export, so it is polled again.
        env.ReplyProxy(actor, new TEvYdbProxy::TEvGetExportToS3OperationResponse(Status(NYdb::EStatus::TRANSPORT_UNAVAILABLE), Ydb::Operations::Operation()));
        env.ExpectProxy<TEvYdbProxy::TEvGetExportToS3OperationRequest>();
        env.ReplyProxy(actor, ExportOperation(5, NYdb::EStatus::CANCELLED, true));
        // The failed attempt releases its export before reporting.
        env.ExpectProxy<TEvYdbProxy::TEvCancelOperationRequest>();
        env.ReplyProxy(actor, new TEvYdbProxy::TEvCancelOperationResponse(Status(NYdb::EStatus::PRECONDITION_FAILED)));
        env.ExpectProxy<TEvYdbProxy::TEvForgetOperationRequest>();
        env.ReplyProxy(actor, new TEvYdbProxy::TEvForgetOperationResponse(Status(NYdb::EStatus::SUCCESS)));
        const auto progress = env.ExpectProgress();
        UNIT_ASSERT_STRING_CONTAINS(progress->Get()->Error, "The export did not complete");
    }

    Y_UNIT_TEST(ImportPreconditionIsBounded) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::Importing, 5, 0);
        env.DescribeOwner(actor);
        // Thirty refusals are waited out; the next one is reported.
        for (int i = 0; i <= 30; ++i) {
            env.AllocateAndForward<TEvImport::TEvCreateImportRequest>(actor);
            auto response = MakeHolder<TEvImport::TEvCreateImportResponse>(0);
            response->Record.MutableResponse()->MutableEntry()->SetStatus(Ydb::StatusIds::PRECONDITION_FAILED);
            env.ReplyPipe(response.Release());
        }
        // Releases the export before reporting.
        env.ExpectProxy<TEvYdbProxy::TEvCancelOperationRequest>();
        env.ReplyProxy(actor, new TEvYdbProxy::TEvCancelOperationResponse(Status(NYdb::EStatus::NOT_FOUND)));
        const auto progress = env.ExpectProgress();
        UNIT_ASSERT(progress);
        UNIT_ASSERT_STRING_CONTAINS(progress->Get()->Error, "Cannot import the snapshot");
    }

    Y_UNIT_TEST(HandOverForgetsOperationsFirst) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::HandingOver, 5, 7);
        env.AllocateAndForward<TEvImport::TEvForgetImportRequest>(actor);
        env.ReplyImport<TEvImport::TEvForgetImportResponse>(actor, Ydb::StatusIds::SUCCESS);
        env.ExpectProxy<TEvYdbProxy::TEvForgetOperationRequest>();
        env.ReplyProxy(actor, new TEvYdbProxy::TEvForgetOperationResponse(Status(NYdb::EStatus::SUCCESS)));
        env.AllocateAndForward<TEvSchemeShard::TEvModifySchemeTransaction>(actor);
        env.ReplyPipe(new TEvSchemeShard::TEvModifySchemeTransactionResult(
            NKikimrScheme::StatusAccepted, 100, SchemeShardId, ""));
        env.ExpectForward<TEvSchemeShard::TEvNotifyTxCompletion>();
        // The controller ends the bootstrap when the STANDBY reaches it; a drain reports what was released.
        env.Runtime.Send(actor, env.Parent, new TEvPrivate::TEvStopBootstrap());
        const auto progress = env.ExpectProgress();
        UNIT_ASSERT(!progress->Get()->Error);
        UNIT_ASSERT(progress->Get()->Released);
    }

    Y_UNIT_TEST(HandOverFailsOnPermanentError) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::HandingOver, 0, 0);
        env.AllocateAndForward<TEvSchemeShard::TEvModifySchemeTransaction>(actor);
        env.ReplyPipe(new TEvSchemeShard::TEvModifySchemeTransactionResult(
            NKikimrScheme::StatusMultipleModifications, 100, SchemeShardId, ""));
        env.AllocateAndForward<TEvSchemeShard::TEvModifySchemeTransaction>(actor);
        env.ReplyPipe(new TEvSchemeShard::TEvModifySchemeTransactionResult(
            NKikimrScheme::StatusAccessDenied, 101, SchemeShardId, ""));
        const auto progress = env.ExpectProgress();
        UNIT_ASSERT_STRING_CONTAINS(progress->Get()->Error, "StatusAccessDenied");
    }

    // A retry demotes only the table this replication left at the path, never one that replaced it.
    Y_UNIT_TEST(PlaceholderResetChecksIdentity) {
        for (const ui64 described : {10, 11}) {
            TActorEnv env;
            TReplication::TBootstrap bootstrap;
            bootstrap.Phase = EPhase::Preparing;
            bootstrap.Id = "bootstrap-id";
            bootstrap.Attempt = 2;
            const auto actor = env.Runtime.Register(CreateBootstrapper(env.Parent, env.YdbProxy, ReplicationId, PathId,
                SchemeShardId, "/Root", bootstrap, TestStorage(), "seed",
                {{1, "/Root/source", "/Root/replica", TPathId(SchemeShardId, 10)}}));
            env.AllocateAndForward<TEvSchemeShard::TEvDescribeScheme>(actor);
            auto result = MakeHolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder>("/Root/replica", TPathId(SchemeShardId, described));
            result->Record.SetStatus(NKikimrScheme::StatusSuccess);
            auto& self = *result->Record.MutablePathDescription()->MutableSelf();
            self.SetSchemeshardId(SchemeShardId);
            self.SetPathId(described);
            result->Record.MutablePathDescription()->MutableTable()->MutableReplicationConfig()->SetImportState(
                NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
            env.ReplyPipe(result.Release());
            if (described == 10) {
                env.AllocateAndForward<TEvSchemeShard::TEvModifySchemeTransaction>(actor);
            } else {
                UNIT_ASSERT_STRING_CONTAINS(env.ExpectProgress()->Get()->Error, "no longer this replication's table");
            }
        }
    }

    // A drop must learn an export that was already requested, or nobody could cancel it.
    Y_UNIT_TEST(StopWaitsForExportInFlight) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::Preparing, 0, 0);
        env.ExpectProxy<TEvYdbProxy::TEvExportToS3Request>();
        env.Runtime.Send(actor, env.Parent, new TEvPrivate::TEvStopBootstrap());
        UNIT_ASSERT(!env.ExpectProgress(TDuration::Seconds(30)));

        Ydb::Operations::Operation operation;
        operation.set_id(ExportOperationId(42));
        operation.set_ready(false);
        operation.set_status(Ydb::StatusIds::SUCCESS);
        env.ReplyProxy(actor, new TEvYdbProxy::TEvExportToS3Response(Status(NYdb::EStatus::SUCCESS), std::move(operation)));
        const auto progress = env.ExpectProgress();
        UNIT_ASSERT(!progress->Get()->Error);
        UNIT_ASSERT_EQUAL(progress->Get()->Phase, EPhase::Exporting);
        UNIT_ASSERT_VALUES_EQUAL(progress->Get()->ExportId, 42);
    }

    Y_UNIT_TEST(StopWhenIdleReportsAtOnce) {
        TActorEnv env;
        const auto actor = env.Bootstrapper(EPhase::Exporting, 5, 0);
        env.ExpectProxy<TEvYdbProxy::TEvGetExportToS3OperationRequest>();
        env.Runtime.Send(actor, env.Parent, new TEvPrivate::TEvStopBootstrap());
        const auto progress = env.ExpectProgress();
        UNIT_ASSERT(!progress->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(progress->Get()->ExportId, 5);
    }
}

Y_UNIT_TEST_SUITE(BootstrapVerification) {
    struct TS3Env: TActorEnv {
        TPortManager Ports;
        const ui16 Port = Ports.GetPort();
        THolder<NWrappers::NTestHelpers::TS3Mock> S3;

        explicit TS3Env(THashMap<TString, TString>&& data) {
            S3 = MakeHolder<NWrappers::NTestHelpers::TS3Mock>(std::move(data),
                NWrappers::NTestHelpers::TS3Mock::TSettings(Port));
            UNIT_ASSERT_C(S3->Start(), S3->GetError());
        }

        TString Verify(const TString& prefix, ui64 exportId) {
            Runtime.Register(CreateBootstrapMarkerVerifier(Parent, ReplicationId, TestStorage(Port), prefix, exportId));
            auto ev = Runtime.GrabEdgeEvent<TEvPrivate::TEvBootstrapMarkerVerified>(Parent);
            return ev->Get()->Error;
        }
    };

    struct TAws {
        TAws() {
            InitAwsAPI();
        }
        ~TAws() {
            ShutdownAwsAPI();
        }
    };

    Y_UNIT_TEST(MarkerVerifier) {
        TAws aws;
        TS3Env env({
            {"/bucket/good/export_complete.json", R"({"export_id": "5"})"},
            {"/bucket/other/export_complete.json", R"({"export_id": "6"})"},
            {"/bucket/garbage/export_complete.json", "not json"},
            {"/bucket/noid/export_complete.json", R"({"id": 5})"},
            {"/bucket/huge/export_complete.json", TString(70_KB, ' ')},
        });
        UNIT_ASSERT_VALUES_EQUAL(env.Verify("good", 5), "");
        UNIT_ASSERT_STRING_CONTAINS(env.Verify("missing", 5), "Cannot read the export completion marker");
        UNIT_ASSERT_STRING_CONTAINS(env.Verify("other", 5), "holds export 6");
        UNIT_ASSERT_STRING_CONTAINS(env.Verify("garbage", 5), "is not a JSON object");
        UNIT_ASSERT_STRING_CONTAINS(env.Verify("noid", 5), "has no usable export_id");
        UNIT_ASSERT_STRING_CONTAINS(env.Verify("huge", 5), "implausible size");
    }

    // Verifying then listing; a transient listing error is retried and a short listing fails with a bounded issue.
    Y_UNIT_TEST(ListingRetriesAndBoundsIssue) {
        TAws aws;
        TS3Env env({{"/bucket/seed/bootstrap-id/attempt-1/export_complete.json", R"({"export_id": "5"})"}});
        const auto actor = env.Bootstrapper(EPhase::Verifying, 5, 0, TestStorage(env.Port),
            {{1, "/Root/a", "/Root/ra"}, {2, "/Root/b", "/Root/rb"}});
        auto list = env.AllocateAndForward<TEvImport::TEvListObjectsInS3ExportRequest>(actor);
        auto response = MakeHolder<TEvImport::TEvListObjectsInS3ExportResponse>();
        response->Record.SetStatus(Ydb::StatusIds::OVERLOADED);
        env.ReplyPipe(response.Release());

        env.ExpectForward<TEvImport::TEvListObjectsInS3ExportRequest>();
        response = MakeHolder<TEvImport::TEvListObjectsInS3ExportResponse>();
        response->Record.SetStatus(Ydb::StatusIds::SUCCESS);
        for (int i = 0; i < 25; ++i) {
            response->Record.MutableResult()->add_items()->set_prefix(Sprintf("seed/bootstrap-id/attempt-1/other-%d", i));
        }
        response->Record.MutableResult()->add_items()->set_prefix("seed/bootstrap-id/attempt-1/1");
        env.ReplyPipe(response.Release());

        env.ExpectProxy<TEvYdbProxy::TEvCancelOperationRequest>();
        env.ReplyProxy(actor, new TEvYdbProxy::TEvCancelOperationResponse(Status(NYdb::EStatus::NOT_FOUND)));
        const auto progress = env.ExpectProgress();
        UNIT_ASSERT_STRING_CONTAINS(progress->Get()->Error, "missing 1 of 2 replicated tables, starting with '2'");
        UNIT_ASSERT_STRING_CONTAINS(progress->Get()->Error, "and 16 more");
    }
}

Y_UNIT_TEST_SUITE(BootstrapStorageResolver) {
    struct TResolverEnv: TActorEnv {
        TActorId SchemeCache;

        TResolverEnv() {
            SchemeCache = Runtime.AllocateEdgeActor();
            Runtime.RegisterService(MakeSchemeCacheID(), SchemeCache);
        }

        TString Resolve(const TString& sourceType, const TString& location, bool aws,
                TBootstrapStorage* out = nullptr,
                NSchemeCache::TSchemeCacheNavigate::EKind kind = NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource,
                const TString& secretPrefix = "/Root/", const TBootstrapStoragePin& pin = {},
                const TPathId& pathId = TPathId(1, 10))
        {
            Runtime.Register(CreateBootstrapStorageResolver(Parent, ReplicationId, "/Root/storage", "/Root", pin));
            auto request = Runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(SchemeCache);
            THolder<NSchemeCache::TSchemeCacheNavigate> navigate(request->Get()->Request.Release());
            auto& entry = navigate->ResultSet.at(0);
            UNIT_ASSERT(!entry.ShowPrivatePath);
            entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
            entry.Kind = kind;
            entry.TableId = TTableId(pathId);
            auto info = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TExternalDataSourceInfo>();
            info->Description.SetSourceType(sourceType);
            info->Description.SetLocation(location);
            if (aws) {
                auto& creds = *info->Description.MutableAuth()->MutableAws();
                creds.SetAwsAccessKeyIdSecretName(secretPrefix + "id");
                creds.SetAwsSecretAccessKeySecretName(secretPrefix + "secret");
            } else {
                info->Description.MutableAuth()->MutableNone();
            }
            entry.ExternalDataSourceInfo = info;
            Runtime.Send(request->Sender, SchemeCache, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(navigate.Release()));
            auto result = Runtime.GrabEdgeEvent<TEvPrivate::TEvResolveBootstrapStorageResult>(Parent);
            if (out && result->Get()->IsSuccess()) {
                *out = result->Get()->Storage;
            }
            return result->Get()->Error;
        }
    };

    Y_UNIT_TEST(Validates) {
        TResolverEnv env;
        UNIT_ASSERT_STRING_CONTAINS(env.Resolve("PostgreSQL", "http://localhost:1/bucket", true),
            "ObjectStorage is required");
        UNIT_ASSERT_STRING_CONTAINS(env.Resolve("ObjectStorage", "http://localhost:1/bucket", false),
            "AUTH_METHOD = 'AWS'");
        UNIT_ASSERT_STRING_CONTAINS(env.Resolve("ObjectStorage", "http://localhost:1/bucket/folder", true),
            "scheme://host[:port]/bucket");
        // The location pinned at CREATE must still hold; credentials are free to change.
        const TBootstrapStoragePin pin{.PathId = TPathId(1, 10), .Endpoint = "localhost:1", .Bucket = "bucket"};
        UNIT_ASSERT_VALUES_EQUAL(env.Resolve("ObjectStorage", "http://localhost:1/bucket", true, nullptr,
            NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource, "/Root/other_", pin), "");
        UNIT_ASSERT_STRING_CONTAINS(env.Resolve("ObjectStorage", "http://localhost:1/moved", true, nullptr,
            NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource, "/Root/", pin), "pinned to localhost:1/bucket");
        UNIT_ASSERT_STRING_CONTAINS(env.Resolve("ObjectStorage", "http://localhost:2/bucket", true, nullptr,
            NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource, "/Root/", pin), "pinned to localhost:1/bucket");
        UNIT_ASSERT_STRING_CONTAINS(env.Resolve("ObjectStorage", "http://localhost:1/bucket", true, nullptr,
            NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource, "/Root/", pin, TPathId(1, 11)),
            "no longer the external data source pinned");

        // Metadata secrets would be looked up in the replication owner's namespace, not the source's.
        UNIT_ASSERT_STRING_CONTAINS(env.Resolve("ObjectStorage", "http://localhost:1/bucket", true, nullptr,
            NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource, ""), "absolute paths of schema secrets");
        UNIT_ASSERT_STRING_CONTAINS(env.Resolve("ObjectStorage", "http://localhost:1/bucket", true, nullptr,
            NSchemeCache::TSchemeCacheNavigate::KindTable), "is not an external data source");

        TBootstrapStorage storage;
        UNIT_ASSERT_VALUES_EQUAL(env.Resolve("ObjectStorage", "https://bucket.storage.example.net", true, &storage), "");
        UNIT_ASSERT_VALUES_EQUAL(storage.Bucket, "bucket");
        UNIT_ASSERT_VALUES_EQUAL(storage.Endpoint, "storage.example.net");
        UNIT_ASSERT(storage.UseHttps);
        UNIT_ASSERT(storage.UseVirtualAddressing);
    }

    Y_UNIT_TEST(RefusesSchemeDowngrade) {
        TResolverEnv env;
        const auto resolve = [&](const TString& location, std::optional<bool> useHttps) {
            const TBootstrapStoragePin pin{.PathId = TPathId(1, 10), .Endpoint = "localhost:1", .Bucket = "bucket",
                .UseHttps = useHttps};
            return env.Resolve("ObjectStorage", location, true, nullptr,
                NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource, "/Root/", pin);
        };
        UNIT_ASSERT_STRING_CONTAINS(resolve("http://localhost:1/bucket", true), "pinned to HTTPS");
        UNIT_ASSERT_VALUES_EQUAL(resolve("https://localhost:1/bucket", true), "");
        UNIT_ASSERT_VALUES_EQUAL(resolve("https://localhost:1/bucket", false), "");
        UNIT_ASSERT_VALUES_EQUAL(resolve("http://localhost:1/bucket", false), "");
        UNIT_ASSERT_VALUES_EQUAL(resolve("http://localhost:1/bucket", std::nullopt), "");
    }
}

Y_UNIT_TEST_SUITE(BootstrapReleaseLifecycle) {
    // A Done replication keeps no source connection once its release is over.
    Y_UNIT_TEST(DoneDropsSourceConnectionAfterRelease) {
        TActorEnv env;
        TActorId proxy;
        TActorId releaser;
        bool poisoned = false;
        auto cancel = env.Runtime.AddObserver<TEvYdbProxy::TEvCancelOperationRequest>([&](auto& ev) {
            proxy = ev->GetRecipientRewrite();
            releaser = ev->Sender;
            ev.Reset();
        });
        auto poison = env.Runtime.AddObserver<TEvents::TEvPoison>([&](auto& ev) {
            poisoned = poisoned || (proxy && ev->GetRecipientRewrite() == proxy);
        });
        auto replication = AutoImportReplication(true, TReplication::EState::Done, EPhase::Completed, 5, 0);
        replication->SetDesiredState(TReplication::EState::Done);
        env.Runtime.Register(new TReplicationHost(replication, env.Parent));
        env.Runtime.WaitFor("the export cancel", [&] { return bool(proxy); });
        UNIT_ASSERT(!poisoned);
        env.Runtime.Send(releaser, proxy, new TEvYdbProxy::TEvCancelOperationResponse(Status(NYdb::EStatus::NOT_FOUND)));
        UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
        env.Runtime.WaitFor("the source connection to be stopped", [&] { return poisoned; });
        UNIT_ASSERT(!replication->GetYdbProxy());
    }
    // DONE, and a Done replication after a restart, release the local import without the source's secret.
    Y_UNIT_TEST(DoneReleasesWithoutSourceCredentials) {
        for (const auto state : {TReplication::EState::Paused, TReplication::EState::Done}) {
            TActorEnv env;
            auto replication = AutoImportReplication(false, state, EPhase::Completed, 5, 7);
            replication->SetDesiredState(TReplication::EState::Done);
            env.Runtime.Register(new TReplicationHost(replication, env.Parent));
            ExpectLocalImportReleased(env);
            UNIT_ASSERT_EQUAL(replication->GetState(), state);
            UNIT_ASSERT(replication->GetBootstrap().Released);
        }
    }
    // FORCE gives up on the source, so it must not wait for the source's secret either.
    Y_UNIT_TEST(ForceReleasesWithoutSourceCredentials) {
        TActorEnv env;
        auto replication = AutoImportReplication(false, TReplication::EState::Removing, EPhase::Importing, 5, 7);
        replication->SetDropSourceCleanupAbandon(true);
        env.Runtime.Register(new TReplicationHost(replication, env.Parent));
        ExpectLocalImportReleased(env);
        UNIT_ASSERT(env.Grab<TEvPrivate::TEvDropReplication>(env.Parent, TDuration::Minutes(1)));
    }
}

}
