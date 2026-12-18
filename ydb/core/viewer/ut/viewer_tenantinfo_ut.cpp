#include "ut_utils.h"

#include <ydb/core/testlib/test_client.h>
#include <ydb/library/testlib/service_mocks/access_service_mock.h>

#include <library/cpp/http/misc/httpcodes.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/testing/unittest/tests_data.h>

namespace NKikimr::NViewerTests {
namespace {

namespace NIam = yandex::cloud::priv::accessservice::v2;

constexpr TStringBuf Batch = R"({"databases":[
    {"database_id":"db-1","folder_id":"folder-1"},
    {"database_id":"db-2","folder_id":"folder-1"},
    {"database_id":"db-3","folder_id":"folder-2"}
]})";

struct TAccessService : TTicketParserAccessServiceMock {
    TVector<NIam::BulkAuthorizeRequest> Batches;

    TAccessService() {
        AllowedServiceTokens = {{"viewer", "folder"}};
        AllowedUserTokens = {"database", "monitoring", "admin"};
        AllowedServicePermissions = {{"viewer-ydb.developerApi.get", "folder"}};
        AllowedUserPermissions = {"database-ydb.developerApi.get", "monitoring-ydb.developerApi.get",
            "admin-ydb.developerApi.get", "subject-ydb.schemas.getMetadata"};
        AllowedResourceIds = {"gizmo", "db-2"};
        UnavailableUserPermissions = {"unavailable-ydb.schemas.getMetadata"};
    }

    grpc::Status BulkAuthorize(grpc::ServerContext* ctx, const NIam::BulkAuthorizeRequest* request,
                               NIam::BulkAuthorizeResponse* response) override {
        // The monitoring service also uses BulkAuthorize to authenticate the caller.
        if (request->actions().items_size() && request->actions().items(0).permission() == "ydb.schemas.getMetadata") {
            with_lock (MetadataMutex) {
                Batches.push_back(*request);
            }
            if (request->iam_token() == "timeout") {
                return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "Timeout");
            }
            if (request->iam_token() == "expired") {
                response->mutable_unauthenticated_error()->set_message("Expired token");
                return grpc::Status::OK;
            }
            if (request->iam_token() == "empty-response") {
                return grpc::Status::OK;
            }
            if (request->iam_token() == "wrong-folder" && request->actions().items(0).resource_path_size() == 2) {
                response->mutable_subject()->mutable_user_account()->set_id("subject");
                auto* denied = response->mutable_results()->add_items();
                denied->set_permission("ydb.schemas.getMetadata");
                denied->mutable_resource_path()->CopyFrom(request->actions().items(0).resource_path());
                denied->mutable_resource_path(1)->set_id("other-folder");
                denied->mutable_permission_denied_error()->set_message("Denied");
                return grpc::Status::OK;
            }
        }
        return TTicketParserAccessServiceMock::BulkAuthorize(ctx, request, response);
    }
};

struct TSetup {
    TPortManager Ports;
    TAccessService AccessService;
    std::unique_ptr<grpc::Server> AccessServer;
    std::unique_ptr<Tests::TServer> Server;
    const ui16 MonPort = Ports.GetPort();
    TKeepAliveHttpClient Http{"localhost", MonPort};
    NJson::TJsonValue Result;

    explicit TSetup(bool enableExtraSidsControl = true, bool configureMonitoring = true) {
        const TString endpoint = "localhost:" + ToString(Ports.GetPort());
        grpc::ServerBuilder builder;
        builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
        builder.RegisterService(&AccessService);
        AccessServer = builder.BuildAndStart();
        UNIT_ASSERT(AccessServer);

        Tests::TServerSettings settings(Ports.GetPort());
        settings.InitKikimrRunConfig().SetUseRealThreads(true).SetDomainName("Root")
            .SetUseSectorMap(true).SetMonitoringPortOffset(MonPort, true);
        settings.AuthConfig.SetUseAccessService(true);
        settings.AuthConfig.SetAccessServiceType("Yandex_v2");
        settings.AuthConfig.SetAccessServiceEndpoint(endpoint);
        settings.AuthConfig.SetUseAccessServiceTLS(false);
        settings.FeatureFlags.SetEnableExtraSidsControlForHttpViewer(enableExtraSidsControl);
        auto* security = settings.AppConfig->MutableDomainsConfig()->MutableSecurityConfig();
        security->SetEnforceUserTokenCheckRequirement(true);
        security->ClearDefaultUserSIDs();
        security->AddAdministrationAllowedSIDs("root@builtin");
        security->AddAdministrationAllowedSIDs("admin@as");
        if (configureMonitoring) {
            security->AddMonitoringAllowedSIDs("monitoring@as");
        }
        security->AddViewerAllowedSIDs("viewer@as");
        security->AddDatabaseAllowedSIDs("database@as");

        Server = std::make_unique<Tests::TServer>(settings);
        Server->EnableGRpc(Ports.GetPort());
        Tests::TClient client(settings);
        client.SetSecurityToken("root@builtin");
        client.InitRootScheme();
        WaitForHttpReady(Http);
    }

    unsigned Post(TStringBuf body = Batch, const char* subject = "subject", const char* authorization = "Bearer viewer",
                  TStringBuf url = "/viewer/tenantinfo") {
        TKeepAliveHttpClient::THeaders headers{{"Content-Type", "application/json"}};
        if (authorization) {
            headers["Authorization"] = authorization;
        }
        if (subject) {
            headers["X-YaCloud-SubjectToken"] = subject;
        }
        TStringStream response;
        const auto status = Http.DoPost(url, body, &response, headers);
        if (status == HTTP_OK) {
            Result = NJson::ReadJsonTree(&response, true);
        }
        return status;
    }
};

} // namespace

Y_UNIT_TEST_SUITE(ViewerTenantInfo) {
    Y_UNIT_TEST(CallerAccess) {
        TSetup setup;
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", nullptr), HTTP_UNAUTHORIZED);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "root@builtin"), HTTP_FORBIDDEN);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer invalid"), HTTP_FORBIDDEN);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer database"), HTTP_FORBIDDEN);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer database", "/viewer/tenantinfo?database=/Root"), HTTP_FORBIDDEN);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer database", "/viewer/json/tenantinfo"), HTTP_FORBIDDEN);
        for (const auto* url : {"/viewer/tenantinfo", "/viewer/tenantinfo?database=", "/viewer/tenantinfo?tenant=/Root",
                                "/viewer/json/tenantinfo?path=/Root"}) {
            TStringStream response;
            UNIT_ASSERT_VALUES_EQUAL_C(setup.Http.DoGet(url, &response, {{"Authorization", "Bearer database"}}), HTTP_BAD_REQUEST, url);
        }
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT(setup.AccessService.Batches.empty());
        }
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer monitoring"), HTTP_OK);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer admin"), HTTP_OK);
    }

    Y_UNIT_TEST(CallerAccessWithoutExtraSidsControl) {
        TSetup setup(/* enableExtraSidsControl */ false);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer database"), HTTP_FORBIDDEN);
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT(setup.AccessService.Batches.empty());
        }
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer viewer", "/viewer/json/tenantinfo"), HTTP_OK);
    }

    Y_UNIT_TEST(EmptyMonitoringSIDsDoNotGrantViewerAccess) {
        TSetup setup(/* enableExtraSidsControl */ true, /* configureMonitoring */ false);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer database"), HTTP_FORBIDDEN);
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT(setup.AccessService.Batches.empty());
        }
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(), HTTP_OK);
    }

    Y_UNIT_TEST(DatabasePermissions) {
        TSetup setup;
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(), HTTP_OK);
        UNIT_ASSERT(setup.Result["allowed_database_ids"] == NJson::TJsonArray{"db-2"});
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT_VALUES_EQUAL(setup.AccessService.Batches.size(), 1);
            const auto& request = setup.AccessService.Batches.front();
            UNIT_ASSERT_VALUES_EQUAL(request.iam_token(), "subject");
            UNIT_ASSERT(request.result_filter() == NIam::BulkAuthorizeRequest::ALL_FAILED);
            UNIT_ASSERT_VALUES_EQUAL(request.actions().items_size(), 3);
            for (int i = 0; i < 3; ++i) {
                const auto& action = request.actions().items(i);
                UNIT_ASSERT_VALUES_EQUAL(action.permission(), "ydb.schemas.getMetadata");
                UNIT_ASSERT_VALUES_EQUAL(action.resource_path_size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(action.resource_path(0).type(), "ydb.database");
                UNIT_ASSERT_VALUES_EQUAL(action.resource_path(0).id(), "db-" + ToString(i + 1));
                UNIT_ASSERT_VALUES_EQUAL(action.resource_path(1).type(), "resource-manager.folder");
                UNIT_ASSERT_VALUES_EQUAL(action.resource_path(1).id(), i == 2 ? "folder-2" : "folder-1");
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "denied"), HTTP_OK);
        UNIT_ASSERT(setup.Result["allowed_database_ids"] == NJson::TJsonArray{});

        UNIT_ASSERT_VALUES_EQUAL(setup.Post(R"({"databases":[
            {"database_id":"db-2","folder_id":"folder-1"},
            {"database_id":"db-2","folder_id":"folder-1"},
            {"database_id":"db-2","folder_id":"folder-2"}
        ]})"), HTTP_OK);
        UNIT_ASSERT(setup.Result["allowed_database_ids"] == NJson::TJsonArray{"db-2"});
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT_VALUES_EQUAL(setup.AccessService.Batches.back().actions().items_size(), 2);
        }
    }

    Y_UNIT_TEST(BatchValidation) {
        TSetup setup;
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, nullptr), HTTP_BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, ""), HTTP_BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "Bearer subject"), HTTP_BAD_REQUEST);
        for (const auto* body : {"{", "{}", R"({"databases":{}})", R"({"databases":[]})",
                R"({"databases":[null]})", R"({"databases":[{"folder_id":"folder"}]})",
                R"({"databases":[{"database_id":"db"}]})", R"({"databases":[{"database_id":"db","folder_id":""}]})",
                R"({"databases":[{"database_id":1,"folder_id":"folder"}]})"}) {
            UNIT_ASSERT_VALUES_EQUAL_C(setup.Post(body), HTTP_BAD_REQUEST, body);
        }
        NJson::TJsonValue batch;
        for (size_t i = 0; i < 1001; ++i) {
            batch["databases"].AppendValue(NJson::TJsonMap{{"database_id", "db-" + ToString(i)}, {"folder_id", "folder"}});
        }
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(NJson::WriteJson(batch, false)), HTTP_BAD_REQUEST);
        batch["databases"].GetArraySafe().pop_back();
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(NJson::WriteJson(batch, false)), HTTP_OK);
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT_VALUES_EQUAL(setup.AccessService.Batches.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(setup.AccessService.Batches.front().actions().items_size(), 1000);
        }
    }

    Y_UNIT_TEST(BatchErrors) {
        TSetup setup;
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "expired"), HTTP_BAD_GATEWAY);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "empty-response"), HTTP_BAD_GATEWAY);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "wrong-folder"), HTTP_BAD_GATEWAY);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "unavailable"), HTTP_BAD_GATEWAY);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "timeout"), HTTP_GATEWAY_TIME_OUT);
    }
}

} // namespace NKikimr::NViewerTests
