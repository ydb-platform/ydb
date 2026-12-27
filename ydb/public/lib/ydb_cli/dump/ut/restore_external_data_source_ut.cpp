#include "restore_scheme_service.h"

#include <ydb/public/lib/ydb_cli/dump/dump.h>
#include <ydb/public/lib/ydb_cli/dump/files/files.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/tests/unit/client/query/mock_query_service.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/tempdir.h>
#include <util/stream/file.h>
#include <util/string/builder.h>

#include <atomic>

namespace NYdb::NDump {
namespace {

class TRestoreTenantSchemeService : public TRestoreSchemeService {
public:
    bool EmptyClusterRoot = false;

    grpc::Status ListDirectory(grpc::ServerContext* context, const Ydb::Scheme::ListDirectoryRequest* request,
        Ydb::Scheme::ListDirectoryResponse* response) override
    {
        if (request->path() != "/" || EmptyClusterRoot) {
            return TRestoreSchemeService::ListDirectory(context, request, response);
        }
        Ydb::Scheme::ListDirectoryResult result;
        auto* root = result.add_children();
        root->set_name("Root");
        root->set_type(Ydb::Scheme::Entry::DATABASE);
        auto& operation = *response->mutable_operation();
        operation.set_ready(true);
        operation.set_status(Ydb::StatusIds::SUCCESS);
        operation.mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }
};

class TRestoreQueryService : public NTests::TMockQueryService {
public:
    TString ExpectedPath;
    TString ExpectedSecret;
    TString ExpectedSetting;
    Ydb::StatusIds::StatusCode CreateStatus = Ydb::StatusIds::SUCCESS;
    std::atomic_uint CreateRequests = 0;
    std::atomic_uint ForbiddenRequests = 0;

    grpc::Status ExecuteQuery(grpc::ServerContext* context, const Ydb::Query::ExecuteQueryRequest* request,
        grpc::ServerWriter<Ydb::Query::ExecuteQueryResponsePart>* writer) override
    {
        Ydb::Query::ExecuteQueryResponsePart response;
        const TString query = request->query_content().text();
        const auto token = context->client_metadata().find("x-ydb-auth-ticket");
        if (token != context->client_metadata().end() && token->second == "restore-user@builtin"
            && query.Contains("CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `" + ExpectedPath + "`")
            && query.Contains("DATABASE_NAME = '/Remote'")
            && query.Contains(ExpectedSetting + " = '" + ExpectedSecret + "'"))
        {
            ++CreateRequests;
            response.set_status(CreateStatus);
            if (CreateStatus != Ydb::StatusIds::SUCCESS) {
                response.add_issues()->set_message("Secret is missing or inaccessible");
            }
        } else {
            // This user can use the secret, but cannot grant access or create SECRET_ACCESS objects.
            ++ForbiddenRequests;
            response.set_status(Ydb::StatusIds::UNAUTHORIZED);
            response.add_issues()->set_message("Secret ACL modification is forbidden");
        }
        writer->Write(response);
        return grpc::Status::OK;
    }
};

struct TRestoreOptions {
    bool MalformedQuery = false;
    TString Database = "/Old";
    TString Folder = "";
    const char* DriverDatabase = nullptr;
    bool EmptyClusterRoot = false;
};

void CheckRestore(const TString& root, bool schemaSecret, Ydb::StatusIds::StatusCode createStatus,
    const TRestoreOptions& options = {})
{
    NTesting::InitPortManagerFromEnv();
    const auto port = NTesting::GetFreePort();
    const TString endpoint = TStringBuilder() << "127.0.0.1:" << port;
    TRestoreTenantSchemeService scheme;
    scheme.EmptyClusterRoot = options.EmptyClusterRoot;
    TRestoreQueryService query;
    query.ExpectedPath = root + options.Folder + "/source";
    query.ExpectedSecret = schemaSecret ? root + "/secrets/token" : "token";
    query.ExpectedSetting = schemaSecret ? "INITIAL_TOKEN_SECRET_PATH" : "INITIAL_TOKEN_SECRET_NAME";
    query.CreateStatus = createStatus;
    auto server = grpc::ServerBuilder()
        .AddListeningPort(endpoint, grpc::InsecureServerCredentials())
        .RegisterService(&scheme)
        .RegisterService(&query)
        .BuildAndStart();
    UNIT_ASSERT(server);

    TTempDir dump;
    const auto path = TFsPath(dump.Name()).Child("source");
    path.MkDirs();
    TFileOutput(path.Child(NFiles::CreateExternalDataSource().FileName)).Write(TStringBuilder()
        << "-- database: \"" << options.Database << "\"\n"
        << (options.MalformedQuery ? "CREATE EXTERNAL TABLE" : "CREATE EXTERNAL DATA SOURCE")
        << " IF NOT EXISTS `source`\nWITH (\n"
        << "  SOURCE_TYPE = 'Ydb',\n  LOCATION = 'localhost:2135',\n  DATABASE_NAME = '/Remote',\n"
        << "  AUTH_METHOD = 'IAM',\n  SERVICE_ACCOUNT_ID = 'service-account',\n"
        << "  RESOURCE_ID = 'resource',\n  " << query.ExpectedSetting << " = '"
        << (schemaSecret ? "/Old/secrets/token" : "token") << "'\n);\n");
    TDriver driver(TDriverConfig().SetEndpoint(endpoint).SetDatabase(options.DriverDatabase ? options.DriverDatabase : root.c_str())
        .SetDiscoveryMode(EDiscoveryMode::Off).SetAuthToken("restore-user@builtin"));
    TClient client(driver);
    const auto result = client.Restore(path.GetPath(), root + options.Folder,
        TRestoreSettings().RestoreACL(false).SavePartialResult(true));
    UNIT_ASSERT_VALUES_EQUAL_C(query.ForbiddenRequests.load(), 0, result.GetIssues().ToString());
    if (options.EmptyClusterRoot && schemaSecret) {
        UNIT_ASSERT_VALUES_EQUAL(query.CreateRequests.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Exactly one cluster root expected");
        return;
    }
    UNIT_ASSERT_VALUES_EQUAL_C(query.CreateRequests.load(), options.MalformedQuery ? 0 : 1, result.GetIssues().ToString());
    const auto expectedStatus = options.MalformedQuery ? EStatus::BAD_REQUEST : static_cast<EStatus>(createStatus);
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expectedStatus, result.GetIssues().ToString());
    if (options.MalformedQuery) {
        UNIT_ASSERT(!result.GetIssues().Empty());
    } else if (createStatus != Ydb::StatusIds::SUCCESS) {
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Secret is missing or inaccessible");
    }
}

} // namespace

Y_UNIT_TEST_SUITE(RestoreExternalDataSource) {
    Y_UNIT_TEST(InitialTokenDoesNotRequireGrantAccess) {
        for (const TString& root : {TString("/Old"), TString("/New")}) {
            for (const bool schemaSecret : {false, true}) {
                CheckRestore(root, schemaSecret, Ydb::StatusIds::SUCCESS);
            }
        }
    }

    Y_UNIT_TEST(MalformedCreateQueryIsRejectedBeforeExecution) {
        CheckRestore("/New", true, Ydb::StatusIds::SUCCESS, {.MalformedQuery = true});
    }

    Y_UNIT_TEST(LegacyDumpWithoutDatabaseKeepsInitialTokenPath) {
        CheckRestore("/Old", true, Ydb::StatusIds::SUCCESS, {.Database = ""});
        CheckRestore("/Old", true, Ydb::StatusIds::SUCCESS, {.Database = "/"});
    }

    Y_UNIT_TEST(PartialRestoreKeepsDatabaseRelativeTokenPath) {
        CheckRestore("/Old", true, Ydb::StatusIds::SUCCESS, {.Folder = "/secrets"});
        CheckRestore("/New", true, Ydb::StatusIds::SUCCESS, {.Folder = "/secrets"});
        CheckRestore("/New", true, Ydb::StatusIds::SUCCESS, {.Database = "/Old/", .Folder = "/secrets"});
        CheckRestore("/Root/tenant", true, Ydb::StatusIds::SUCCESS, {.Folder = "/secrets", .DriverDatabase = "tenant"});
        CheckRestore("/Root", true, Ydb::StatusIds::SUCCESS, {.Folder = "/secrets", .DriverDatabase = ""});
    }

    Y_UNIT_TEST(OnlyInitialTokenPathNeedsClusterRootLookup) {
        const TRestoreOptions options{.DriverDatabase = "", .EmptyClusterRoot = true};
        CheckRestore("/Root", true, Ydb::StatusIds::SUCCESS, options);
        CheckRestore("/Root", false, Ydb::StatusIds::SUCCESS, options);
    }

    Y_UNIT_TEST(SecretValidationErrorsArePropagated) {
        for (const auto status : {Ydb::StatusIds::BAD_REQUEST, Ydb::StatusIds::UNAUTHORIZED}) {
            CheckRestore("/New", true, status);
        }
    }
}

} // namespace NYdb::NDump
