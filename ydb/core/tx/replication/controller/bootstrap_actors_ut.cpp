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

// Answers every navigate with an ObjectStorage external data source.
class TStorageCache: public TActorBootstrapped<TStorageCache> {
public:
    TStorageCache(const TString& location, const TPathId& pathId)
        : Location(location)
        , PathId(pathId)
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySet, Handle);
        }
    }

private:
    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& ev) {
        THolder<NSchemeCache::TSchemeCacheNavigate> navigate(ev->Get()->Request.Release());
        auto& entry = navigate->ResultSet.at(0);
        entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
        entry.Kind = NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource;
        entry.TableId = TTableId(PathId);
        auto info = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TExternalDataSourceInfo>();
        info->Description.SetSourceType("ObjectStorage");
        info->Description.SetLocation(Location);
        auto& aws = *info->Description.MutableAuth()->MutableAws();
        aws.SetAwsAccessKeyIdSecretName("/Root/id");
        aws.SetAwsSecretAccessKeySecretName("/Root/secret");
        entry.ExternalDataSourceInfo = info;
        Send(ev->Sender, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(navigate.Release()));
    }

    const TString Location;
    const TPathId PathId;
};

const TPathId StoragePathId(1, 10);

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

    // A release that looks an operation up resolves the storage location first.
    void ServeStorage(const TString& location = "http://localhost:1/bucket", const TPathId& pathId = StoragePathId) {
        Runtime.RegisterService(MakeSchemeCacheID(), Runtime.Register(new TStorageCache(location, pathId)));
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

    void ReplyPathNotExist() {
        auto result = MakeHolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder>("/Root/replica", TPathId());
        result->Record.SetStatus(NKikimrScheme::StatusPathDoesNotExist);
        ReplyPipe(result.Release());
    }

    void ReplyProxy(const TActorId&, IEventBase* ev) {
        Runtime.Send(LastSender, YdbProxy, ev);
    }

    TEvPrivate::TEvBootstrapReleased::TPtr ExpectReleased(TDuration timeout = TDuration::Minutes(1)) {
        return Grab<TEvPrivate::TEvBootstrapReleased>(Parent, timeout);
    }

    TActorId Releaser(ui64 exportId, ui64 importId, const TBootstrapReleaseSettings& settings) {
        return Runtime.Register(CreateBootstrapReleaser(Parent, YdbProxy, ReplicationId, SchemeShardId,
            "/Root", exportId, importId, settings));
    }

};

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

} // anonymous namespace

using TPairs = TVector<std::pair<TString, TString>>;

struct TImportOrigin {
    TString Owner = "owner@builtin";
    TString Endpoint = "localhost:1";
    TString Bucket = "bucket";
};

// SchemeShard's answer to the uid lookup: the import labeled with it, or a refused request.
THolder<TEvImport::TEvCreateImportResponse> ImportFound(ui64 id, const TPairs& items, const TImportOrigin& origin = {}) {
    auto response = MakeHolder<TEvImport::TEvCreateImportResponse>(0);
    auto& entry = *response->Record.MutableResponse()->MutableEntry();
    entry.SetStatus(Ydb::StatusIds::SUCCESS);
    entry.SetId(id);
    entry.SetUserSID(origin.Owner);
    entry.MutableImportFromS3Settings()->set_endpoint(origin.Endpoint);
    entry.MutableImportFromS3Settings()->set_bucket(origin.Bucket);
    entry.MutableImportFromS3Settings()->set_no_acl(true);
    for (const auto& [src, dst] : items) {
        auto& item = *entry.MutableImportFromS3Settings()->add_items();
        item.set_source_prefix(src);
        item.set_destination_path(dst);
    }
    return response;
}

THolder<TEvImport::TEvCreateImportResponse> ImportNotFound() {
    auto response = MakeHolder<TEvImport::TEvCreateImportResponse>(0);
    response->Record.MutableResponse()->MutableEntry()->SetStatus(Ydb::StatusIds::BAD_REQUEST);
    return response;
}

// The lookup carries the uid and cannot create an import: its only item has no destination.
void ExpectImportLookup(TActorEnv& env, const TString& uid, bool describeOwner = true) {
    if (describeOwner) {
        env.DescribeOwner({}); // the replication's owner, which the import must have
    }
    const auto request = describeOwner
        ? env.ExpectForward<TEvImport::TEvCreateImportRequest>()
        : env.AllocateAndForward<TEvImport::TEvCreateImportRequest>({});
    UNIT_ASSERT_VALUES_EQUAL(request->Record.GetDatabaseName(), "/Root");
    const auto& create = request->Record.GetRequest();
    UNIT_ASSERT_VALUES_EQUAL(create.GetOperationParams().labels().at("uid"), uid);
    UNIT_ASSERT_VALUES_EQUAL(create.GetImportFromS3Settings().items_size(), 1);
    UNIT_ASSERT(!create.GetImportFromS3Settings().items(0).destination_path());
    UNIT_ASSERT(!create.GetImportFromS3Settings().source_prefix());
}

const TString Uid = "asyncrepl/bootstrap-id/attempt-1";
const TString Attempt = "seed/bootstrap-id/attempt-1";

struct TListedExport {
    ui64 Id;
    TPairs Items; // source path, destination prefix
    TString Bucket = "bucket";
    TString Endpoint = "localhost:1";
};

Ydb::Operations::Operation ExportEntry(const TListedExport& entry) {
    Ydb::Operations::Operation operation;
    operation.set_id(ExportOperationId(entry.Id));
    operation.set_status(Ydb::StatusIds::SUCCESS);
    Ydb::Export::ExportToS3Metadata metadata;
    metadata.mutable_settings()->set_endpoint(entry.Endpoint);
    metadata.mutable_settings()->set_bucket(entry.Bucket);
    for (const auto& [src, dst] : entry.Items) {
        auto& item = *metadata.mutable_settings()->add_items();
        item.set_source_path(src);
        item.set_destination_prefix(dst);
    }
    operation.mutable_metadata()->PackFrom(metadata);
    return operation;
}

TEvYdbProxy::TEvListExportToS3OperationsResponse* ExportsListed(const TVector<TListedExport>& exports,
        const TString& next = "")
{
    std::vector<NYdb::NExport::TExportToS3Response> list;
    for (const auto& entry : exports) {
        list.emplace_back(Status(NYdb::EStatus::SUCCESS), ExportEntry(entry));
    }
    return new TEvYdbProxy::TEvListExportToS3OperationsResponse(
        NYdb::NOperation::TOperationsList<NYdb::NExport::TExportToS3Response>(Status(NYdb::EStatus::SUCCESS),
            std::move(list), next));
}

TString OperationId(const TEvYdbProxy::TEvCancelOperationRequest& ev) {
    return TString(std::get<0>(ev.GetArgs()).ToString());
}


TBootstrapReleaseSettings LostImport(TVector<std::pair<ui64, TString>> destinations = {}, bool abandon = false,
    std::optional<TString> owner = std::nullopt)
{
    return {.Cancel = true, .Abandon = abandon, .Destinations = std::move(destinations), .ReplicationPathId = PathId,
        .ImportUid = Uid, .AttemptPrefix = Attempt, .ImportOwner = std::move(owner),
        .StorageEndpoint = "localhost:1", .StorageBucket = "bucket"};
}

TBootstrapReleaseSettings LostExport(TVector<std::pair<ui64, TString>> sources = {{1, "/Root/source"}}) {
    return {.Cancel = true, .ExportAttemptPrefix = Attempt, .Sources = std::move(sources),
        .StorageEndpoint = "localhost:1", .StorageBucket = "bucket"};
}

void ExpectExportReleased(TActorEnv& env, const TActorId& actor, ui64 id) {
    const auto cancel = env.ExpectProxy<TEvYdbProxy::TEvCancelOperationRequest>();
    UNIT_ASSERT_VALUES_EQUAL(OperationId(*cancel->Get()), ExportOperationId(id));
    env.ReplyProxy(actor, new TEvYdbProxy::TEvCancelOperationResponse(Status(NYdb::EStatus::SUCCESS)));
    env.ExpectProxy<TEvYdbProxy::TEvForgetOperationRequest>();
    env.ReplyProxy(actor, new TEvYdbProxy::TEvForgetOperationResponse(Status(NYdb::EStatus::SUCCESS)));
}

Y_UNIT_TEST_SUITE(BootstrapReleaser) {
    // A create accepted by SchemeShard but never persisted is found exactly, by the attempt's uid.
    Y_UNIT_TEST(FindsImportOfLostCreateByUid) {
        TActorEnv env;
        env.Releaser(0, 0, LostImport({{1, "/Root/replica"}}, true));
        ExpectImportLookup(env, Uid);
        env.ReplyPipe(ImportFound(9, {{Attempt + "/1", "/Root/replica"}}).Release());
        // FORCE does not abandon a local import: it races the removal of the destinations.
        const auto cancel = env.AllocateAndForward<TEvImport::TEvCancelImportRequest>({});
        UNIT_ASSERT_VALUES_EQUAL(cancel->Record.GetRequest().GetId(), 9);
        env.ReplyImport<TEvImport::TEvCancelImportResponse>({}, Ydb::StatusIds::SUCCESS);
        env.AllocateAndForward<TEvImport::TEvForgetImportRequest>({});
        env.ReplyImport<TEvImport::TEvForgetImportResponse>({}, Ydb::StatusIds::SUCCESS);
        env.ExpectForward<TEvSchemeShard::TEvDescribeScheme>();
        env.ReplyPathNotExist();
        const auto released = env.ExpectReleased();
        UNIT_ASSERT(!released->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(released->Get()->ImportId, 0); // matched against the persisted id
    }

    // An import with the uid but not exactly the attempt's (snapshot, table) pairs is left alone.
    Y_UNIT_TEST(SkipsIndependentRestoreOfAttempt) {
        const TVector<std::pair<ui64, TString>> destinations = {{1, "/Root/replica"}, {2, "/Root/replica2"}};
        for (const auto& items : TVector<TPairs>{
            {{Attempt + "/1", "/Root/replica"}},
            {{Attempt + "/1", "/Root/replica"}, {Attempt + "/2", "/Root/restored"}},
            {{Attempt + "/1", "/Root/replica"}, {Attempt + "/1", "/Root/replica"}},
            {{Attempt + "/1", "/Root/replica"}, {Attempt + "/2", "/Root/replica2"}, {Attempt + "/3", "/Root/replica3"}},
        }) {
            TActorEnv env;
            env.Releaser(0, 0, LostImport(destinations));
            ExpectImportLookup(env, Uid);
            env.ReplyPipe(ImportFound(7, items).Release());
            UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
        }
        TActorEnv env;
        env.Releaser(0, 0, LostImport(destinations));
        ExpectImportLookup(env, Uid);
        env.ReplyPipe(ImportFound(9, {{Attempt + "/2", "/Root/replica2"}, {Attempt + "/1", "/Root/replica"}}).Release());
        const auto cancel = env.AllocateAndForward<TEvImport::TEvCancelImportRequest>({});
        UNIT_ASSERT_VALUES_EQUAL(cancel->Record.GetRequest().GetId(), 9);
    }

    // The uid and the pairs are not enough: an import of another owner or storage is someone else's restore.
    Y_UNIT_TEST(SkipsImportOfAnotherOwnerOrBucket) {
        const TPairs items = {{Attempt + "/1", "/Root/replica"}};
        for (const auto& origin : TVector<TImportOrigin>{
            {.Owner = "mallory@builtin"},
            {.Endpoint = "localhost:2"},
            {.Bucket = "other-bucket"},
        }) {
            TActorEnv env;
            env.Releaser(0, 0, LostImport({{1, "/Root/replica"}}));
            ExpectImportLookup(env, Uid);
            env.ReplyPipe(ImportFound(7, items, origin).Release());
            UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
            UNIT_ASSERT(!env.Grab<TEvTxUserProxy::TEvAllocateTxId>(env.TxProxy, TDuration::Seconds(1)));
        }
        TActorEnv env;
        env.Releaser(0, 0, LostImport({{1, "/Root/replica"}}));
        ExpectImportLookup(env, Uid);
        env.ReplyPipe(ImportFound(9, items).Release());
        const auto cancel = env.AllocateAndForward<TEvImport::TEvCancelImportRequest>({});
        UNIT_ASSERT_VALUES_EQUAL(cancel->Record.GetRequest().GetId(), 9);
    }

    // Without the replication's owner nothing can be adopted; a bounded release reports it once out of attempts.
    Y_UNIT_TEST(ImportLookupNeedsReplicationOwner) {
        TActorEnv env;
        auto settings = LostImport({{1, "/Root/replica"}});
        settings.MaxAttempts = 2;
        env.Releaser(0, 0, settings);
        for (int i = 0; i < 2; ++i) {
            const auto describe = env.AllocateAndForward<TEvSchemeShard::TEvDescribeScheme>({});
            UNIT_ASSERT_VALUES_EQUAL(describe->Record.GetPathId(), PathId.LocalPathId);
            env.ReplyPathNotExist();
        }
        UNIT_ASSERT_STRING_CONTAINS(env.ExpectReleased()->Get()->Error, "cannot describe the replication");
    }

    // A drop's release (unbounded, even FORCE) keeps looking the owner up rather than leave the import unidentified.
    Y_UNIT_TEST(OwnerLookupIsRetriedUntilDescribed) {
        TActorEnv env;
        env.Releaser(0, 0, LostImport({{1, "/Root/replica"}}, true));
        env.AllocateAndForward<TEvSchemeShard::TEvDescribeScheme>({});
        env.ReplyPathNotExist();
        UNIT_ASSERT(!env.ExpectReleased(TDuration::Seconds(30)));
        ExpectImportLookup(env, Uid);
        env.ReplyPipe(ImportFound(9, {{Attempt + "/1", "/Root/replica"}}).Release());
        const auto cancel = env.AllocateAndForward<TEvImport::TEvCancelImportRequest>({});
        UNIT_ASSERT_VALUES_EQUAL(cancel->Record.GetRequest().GetId(), 9);
    }

    // The owner persisted for the create is used, not the replication's current one, so a transfer changes nothing.
    Y_UNIT_TEST(PersistedOwnerFindsImportAfterOwnerChange) {
        TActorEnv env;
        env.Releaser(0, 0, LostImport({{1, "/Root/replica"}}, false, "alice@builtin"));
        ExpectImportLookup(env, Uid, false); // no describe of the replication
        env.ReplyPipe(ImportFound(9, {{Attempt + "/1", "/Root/replica"}}, {.Owner = "alice@builtin"}).Release());
        const auto cancel = env.AllocateAndForward<TEvImport::TEvCancelImportRequest>({});
        UNIT_ASSERT_VALUES_EQUAL(cancel->Record.GetRequest().GetId(), 9);
    }

    Y_UNIT_TEST(NoImportOfLostCreate) {
        TActorEnv env;
        env.Releaser(0, 0, LostImport());
        ExpectImportLookup(env, Uid);
        env.ReplyPipe(ImportNotFound().Release());
        UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
    }

    Y_UNIT_TEST(ImportLookupIsResentUntilDelivered) {
        TActorEnv env;
        env.Releaser(0, 0, LostImport());
        ExpectImportLookup(env, Uid);
        env.DeliveryProblem({});
        ExpectImportLookup(env, Uid, false);
        env.ReplyPipe(ImportNotFound().Release());
        UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
    }

    // Without a location given, the lookup takes it from the external data source: SchemeShard keeps it as at CREATE.
    Y_UNIT_TEST(LookupResolvesStorageLocation) {
        TActorEnv env;
        env.ServeStorage("http://localhost:2/bucket");
        auto settings = LostExport();
        settings.StorageEndpoint.clear();
        settings.StorageBucket.clear();
        settings.StoragePath = "/Root/storage";
        settings.StoragePathId = StoragePathId;
        const auto actor = env.Releaser(0, 0, settings);
        env.ExpectProxy<TEvYdbProxy::TEvListExportToS3OperationsRequest>();
        const TPairs items = {{"/Root/source", Attempt + "/1"}};
        env.ReplyProxy(actor, ExportsListed({{5, items}, {42, items, "bucket", "localhost:2"}}));
        ExpectExportReleased(env, actor, 42);
        UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
    }

    // An unknown location adopts nothing and keeps the obligation; FORCE goes on without it.
    Y_UNIT_TEST(UnresolvedStorageLocationKeepsObligation) {
        for (const bool abandon : {false, true}) {
            TActorEnv env;
            env.ServeStorage("http://localhost:1/bucket", TPathId(1, 11));
            auto settings = LostExport();
            settings.StorageEndpoint.clear();
            settings.StorageBucket.clear();
            settings.StoragePath = "/Root/storage";
            settings.StoragePathId = StoragePathId;
            settings.MaxAttempts = 2;
            settings.Abandon = abandon;
            env.Releaser(0, 0, settings);
            const auto released = env.ExpectReleased();
            UNIT_ASSERT_VALUES_EQUAL_C(bool(released->Get()->Error), !abandon, released->Get()->Error);
            if (!abandon) {
                UNIT_ASSERT_STRING_CONTAINS(released->Get()->Error, "Cannot resolve the storage location");
            }
        }
    }

    // An export the source accepted before its id was persisted is found by its attempt and bucket and released.
    Y_UNIT_TEST(AdoptsExportOfLostCreate) {
        TActorEnv env;
        const auto actor = env.Releaser(0, 0, LostExport());
        env.ExpectProxy<TEvYdbProxy::TEvListExportToS3OperationsRequest>();
        env.ReplyProxy(actor, ExportsListed({
            {6, {{"/Root/source", "backups/1"}}},
            {7, {{"/Root/other", Attempt + "/1"}}},
            {8, {{"/Root/source", "seed/bootstrap-id/attempt-10/1"}}},
            {42, {{"/Root/source", Attempt + "/1"}}},
        }));
        ExpectExportReleased(env, actor, 42);
        const auto released = env.ExpectReleased();
        UNIT_ASSERT(!released->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(released->Get()->ExportId, 0); // matched against the persisted id
    }

    // The same tables and object keys in another bucket, or only part of the attempt, are someone else's backup.
    Y_UNIT_TEST(SkipsExportToAnotherBucket) {
        TActorEnv env;
        const auto actor = env.Releaser(0, 0, LostExport({{1, "/Root/source"}, {2, "/Root/source2"}}));
        env.ExpectProxy<TEvYdbProxy::TEvListExportToS3OperationsRequest>();
        const TPairs items = {{"/Root/source", Attempt + "/1"}, {"/Root/source2", Attempt + "/2"}};
        env.ReplyProxy(actor, ExportsListed({
            {5, items, "other-bucket"},
            {6, items, "bucket", "localhost:2"},
            {7, {{"/Root/source", Attempt + "/1"}}},
            {8, {items[0], items[1], {"/Root/source3", Attempt + "/3"}}},
            {42, items},
        }));
        ExpectExportReleased(env, actor, 42);
        UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
    }

    // Two equal passes are needed to prove the export is absent; a changed list is scanned again.
    Y_UNIT_TEST(NoExportOfLostCreate) {
        TActorEnv env;
        const auto actor = env.Releaser(0, 0, LostExport());
        const auto other = [](ui64 id) { return TListedExport{id, {{"/Root/source", "seed/bootstrap-id/attempt-10/1"}}}; };
        for (const auto& pass : TVector<TVector<TListedExport>>{{other(8), other(9)}, {other(8)}, {other(8)}}) {
            const auto list = env.ExpectProxy<TEvYdbProxy::TEvListExportToS3OperationsRequest>();
            UNIT_ASSERT_VALUES_EQUAL(TString(std::get<1>(list->Get()->GetArgs())), "");
            env.ReplyProxy(actor, ExportsListed(pass));
        }
        UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
    }

    // A source whose exports change under every pass bounds the scans: an error, or FORCE gives up quietly.
    Y_UNIT_TEST(ChangingExportListIsBounded) {
        const auto other = [](ui64 id) { return TListedExport{id, {{"/Root/other", "backups/1"}}}; };
        {
            TActorEnv env;
            auto settings = LostExport();
            settings.MaxAttempts = 3;
            const auto actor = env.Releaser(0, 0, settings);
            for (ui64 id = 1; id <= 4; ++id) {
                env.ExpectProxy<TEvYdbProxy::TEvListExportToS3OperationsRequest>();
                env.ReplyProxy(actor, ExportsListed({other(id)}));
            }
            UNIT_ASSERT_STRING_CONTAINS(env.ExpectReleased()->Get()->Error, "kept changing");
        }
        TActorEnv env;
        auto settings = LostExport();
        settings.Abandon = true;
        const auto actor = env.Releaser(0, 0, settings);
        for (ui64 id = 1; id <= 13; ++id) {
            env.ExpectProxy<TEvYdbProxy::TEvListExportToS3OperationsRequest>();
            env.ReplyProxy(actor, ExportsListed({other(id)}));
        }
        UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
    }

    // A forget between pages moves the export to an earlier page; the next pass finds it there.
    Y_UNIT_TEST(ExportShiftedToEarlierPageIsFound) {
        TActorEnv env;
        const auto actor = env.Releaser(0, 0, LostExport());
        const auto other = [](ui64 id) { return TListedExport{id, {{"/Root/other", "backups/1"}}}; };
        env.ExpectProxy<TEvYdbProxy::TEvListExportToS3OperationsRequest>();
        env.ReplyProxy(actor, ExportsListed({other(1), other(2)}, "2"));
        const auto page = env.ExpectProxy<TEvYdbProxy::TEvListExportToS3OperationsRequest>();
        UNIT_ASSERT_VALUES_EQUAL(TString(std::get<1>(page->Get()->GetArgs())), "2");
        env.ReplyProxy(actor, ExportsListed({other(4)}));
        const auto again = env.ExpectProxy<TEvYdbProxy::TEvListExportToS3OperationsRequest>();
        UNIT_ASSERT_VALUES_EQUAL(TString(std::get<1>(again->Get()->GetArgs())), "");
        env.ReplyProxy(actor, ExportsListed({other(2), {42, {{"/Root/source", Attempt + "/1"}}}}, "2"));
        ExpectExportReleased(env, actor, 42);
        UNIT_ASSERT(!env.ExpectReleased()->Get()->Error);
    }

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

Y_UNIT_TEST_SUITE(BootstrapVerification) {
    struct TS3Env: TActorEnv {
        TPortManager Ports;
        const ui16 Port = Ports.GetPort();
        THolder<NWrappers::NTestHelpers::TS3Mock> S3;

        explicit TS3Env(THashMap<TString, TString>&& data,
                std::function<TString(TStringBuf method, TStringBuf path)> errorResponse = {}) {
            NWrappers::NTestHelpers::TS3Mock::TSettings settings(Port);
            settings.ErrorResponse = std::move(errorResponse);
            S3 = MakeHolder<NWrappers::NTestHelpers::TS3Mock>(std::move(data), settings);
            UNIT_ASSERT_C(S3->Start(), S3->GetError());
        }

        TString Verify(const TString& prefix, ui64 exportId, TVector<TString> objects = {}) {
            Runtime.Register(CreateBootstrapMarkerVerifier(Parent, ReplicationId, TestStorage(Port), prefix, exportId,
                std::move(objects)));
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

    Y_UNIT_TEST(TransientMarkerErrorsAreRetried) {
        TAws aws;
        auto failures = std::make_shared<THashMap<TString, ui32>>();
        TS3Env env({
            {"/bucket/flaky/export_complete.json", R"({"export_id": "5"})"},
        }, [failures](TStringBuf method, TStringBuf path) -> TString {
            if (path != "/bucket/flaky/export_complete.json" || (*failures)[TString(method)]++) {
                return {};
            }
            if (method == "HEAD") {
                return "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n";
            }
            // A truncated ranged read, as InvalidRangeResponse.
            return "HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\nContent-Range: bytes 0-1/18\r\n\r\n{\"";
        });
        UNIT_ASSERT_VALUES_EQUAL(env.Verify("flaky", 5), "");
        UNIT_ASSERT_VALUES_EQUAL((*failures)["HEAD"], 2);
        UNIT_ASSERT_VALUES_EQUAL((*failures)["GET"], 2);
        UNIT_ASSERT_STRING_CONTAINS(env.Verify("missing", 5), "Cannot read the export completion marker");
    }

    // Each target's metadata.json is checked directly, however many objects sort before it.
    Y_UNIT_TEST(MetadataBeyondFirstListingPage) {
        TAws aws;
        THashMap<TString, TString> data = {
            {"/bucket/seed/bootstrap-id/attempt-1/export_complete.json", R"({"export_id": "5"})"},
            {"/bucket/seed/bootstrap-id/attempt-1/1/metadata.json", "{}"},
            {"/bucket/seed/bootstrap-id/attempt-1/2/metadata.json", "{}"},
        };
        for (int i = 0; i < 1100; ++i) {
            data.emplace(Sprintf("/bucket/seed/bootstrap-id/attempt-1/0/data_%04d.csv", i), "x");
        }
        TS3Env env(std::move(data));
        const TVector<TString> objects = {Attempt + "/1", Attempt + "/2"};
        UNIT_ASSERT_VALUES_EQUAL(env.Verify(Attempt, 5, objects), "");
        UNIT_ASSERT_STRING_CONTAINS(env.Verify(Attempt, 5, {Attempt + "/1", Attempt + "/3", Attempt + "/4"}),
            "missing 2 of 3 replicated tables, starting with '" + Attempt + "/3/metadata.json'");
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
                const TString& secretPrefix = "/Root/", const TPathId& expected = {},
                const TPathId& pathId = TPathId(1, 10), std::optional<TBootstrapStorage>* resolved = nullptr)
        {
            Runtime.Register(CreateBootstrapStorageResolver(Parent, ReplicationId, "/Root/storage", "/Root", expected));
            auto request = Runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(SchemeCache);
            THolder<NSchemeCache::TSchemeCacheNavigate> navigate(request->Get()->Request.Release());
            auto& entry = navigate->ResultSet.at(0);
            UNIT_ASSERT(!entry.ShowPrivatePath);
            UNIT_ASSERT(entry.SyncVersion);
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
                creds.SetAwsRegion("ru-central1");
            } else {
                info->Description.MutableAuth()->MutableNone();
            }
            entry.ExternalDataSourceInfo = info;
            Runtime.Send(request->Sender, SchemeCache, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(navigate.Release()));
            auto result = Runtime.GrabEdgeEvent<TEvPrivate::TEvResolveBootstrapStorageResult>(Parent);
            if (out && result->Get()->IsSuccess()) {
                *out = result->Get()->Storage;
            }
            if (resolved) {
                *resolved = result->Get()->LocationResolved ? std::optional(result->Get()->Storage) : std::nullopt;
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
        // The external data source referenced at CREATE.
        UNIT_ASSERT_VALUES_EQUAL(env.Resolve("ObjectStorage", "http://localhost:1/bucket", true, nullptr,
            NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource, "/Root/", TPathId(1, 10)), "");
        UNIT_ASSERT_STRING_CONTAINS(env.Resolve("ObjectStorage", "http://localhost:1/bucket", true, nullptr,
            NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource, "/Root/", TPathId(1, 10), TPathId(1, 11)),
            "no longer the external data source referenced");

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
        UNIT_ASSERT_VALUES_EQUAL(storage.Region, "ru-central1");
    }

    // Credentials may have changed since CREATE; the location still serves a release.
    Y_UNIT_TEST(ReportsLocationWithCredentialError) {
        TResolverEnv env;
        std::optional<TBootstrapStorage> location;
        for (const auto& [aws, prefix] : TVector<std::pair<bool, TString>>{{false, "/Root/"}, {true, ""}}) {
            UNIT_ASSERT(env.Resolve("ObjectStorage", "http://localhost:2/bucket", aws, nullptr,
                NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource, prefix, {}, TPathId(1, 10), &location));
            UNIT_ASSERT(location);
            UNIT_ASSERT_VALUES_EQUAL(location->Endpoint, "localhost:2");
            UNIT_ASSERT_VALUES_EQUAL(location->Bucket, "bucket");
            UNIT_ASSERT(!location->UseHttps);
        }
        UNIT_ASSERT(env.Resolve("ObjectStorage", "http://localhost:1/bucket", true, nullptr,
            NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource, "/Root/", TPathId(1, 10), TPathId(1, 11), &location));
        UNIT_ASSERT(!location);
    }
}

}
