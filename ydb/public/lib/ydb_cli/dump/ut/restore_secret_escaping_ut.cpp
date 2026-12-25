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

class TSecretQueryService : public NTests::TMockQueryService {
public:
    std::atomic_uint Grants = 0;
    std::atomic_uint Revokes = 0;
    std::atomic_uint Creates = 0;

    grpc::Status ExecuteQuery(grpc::ServerContext*, const Ydb::Query::ExecuteQueryRequest* request,
        grpc::ServerWriter<Ydb::Query::ExecuteQueryResponsePart>* writer) override
    {
        const TString sql = request->query_content().text();
        Ydb::Query::ExecuteQueryResponsePart response;
        response.set_status(Ydb::StatusIds::SUCCESS);
        if (sql.StartsWith(R"(GRANT describe schema ON `/New/a\\b` TO )")) {
            ++Grants;
        } else if (sql.StartsWith(R"(REVOKE describe schema ON `/New/a\\b` FROM )")) {
            ++Revokes;
        } else if (sql.Contains("CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `/New/source`")
            && sql.Contains(R"(PASSWORD_SECRET_PATH = '/New/a\\b')"))
        {
            ++Creates;
        } else {
            response.set_status(Ydb::StatusIds::BAD_REQUEST);
            response.add_issues()->set_message("Unexpected SQL: " + sql);
        }
        writer->Write(response);
        return grpc::Status::OK;
    }
};

} // namespace

Y_UNIT_TEST_SUITE(RestoreSecretEscaping) {
    Y_UNIT_TEST(ExternalDataSourceChecksEscapedSecretPath) {
        NTesting::InitPortManagerFromEnv();
        const TString endpoint = TStringBuilder() << "127.0.0.1:" << NTesting::GetFreePort();
        TRestoreSchemeService scheme;
        TSecretQueryService query;
        auto server = grpc::ServerBuilder()
            .AddListeningPort(endpoint, grpc::InsecureServerCredentials())
            .RegisterService(&scheme)
            .RegisterService(&query)
            .BuildAndStart();
        UNIT_ASSERT(server);

        TTempDir dump;
        const auto path = TFsPath(dump.Name()).Child("source");
        path.MkDirs();
        TFileOutput(path.Child(NFiles::CreateExternalDataSource().FileName)).Write(R"sql(-- ydb dump settings: yql-v1
-- database: "/Root"
CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source`
WITH (
  SOURCE_TYPE = 'PostgreSQL',
  LOCATION = 'localhost:5432',
  DATABASE_NAME = 'db',
  AUTH_METHOD = 'BASIC',
  LOGIN = 'login',
  PASSWORD_SECRET_PATH = '/Root/a\x5Cb'
);
)sql");

        TDriver driver(TDriverConfig().SetEndpoint(endpoint).SetDatabase("/New").SetDiscoveryMode(EDiscoveryMode::Off));
        TClient client(driver);
        const auto result = client.Restore(path.GetPath(), "/New",
            TRestoreSettings().RestoreACL(false).SavePartialResult(true));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(query.Grants.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(query.Revokes.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(query.Creates.load(), 1);
    }
}

} // namespace NYdb::NDump
