#include "bootstrap_marker.h"
#include "bootstrap_storage.h"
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

constexpr ui64 ReplicationId = 1;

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

};

} // anonymous namespace

const TString Attempt = "seed/bootstrap-id/attempt-1";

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
