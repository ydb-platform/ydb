#include "mock_env.h"

#include <ydb/public/api/grpc/ydb_query_v1.grpc.pb.h>
#include <ydb/public/lib/ydb_cli/dump/files/files.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>

#include <util/string/cast.h>

#include <string>
#include <tuple>

namespace {

class TDeniedQueries : public TMockGrpcServiceBase<Ydb::Query::V1::QueryService::Service> {
public:
    grpc::Status CreateSession(grpc::ServerContext*, const Ydb::Query::CreateSessionRequest*, Ydb::Query::CreateSessionResponse* response) override {
        response->set_status(Ydb::StatusIds::UNAUTHORIZED);
        return grpc::Status::OK;
    }
};

class TInferenceFixture : public TCliTestFixture {
    void AddServices() override {
        AddService<TDiscoveryImpl>("localhost", FromString<ui16>(TStringBuf(GetAddress()).RNextTok(':')));
        AddService<TDeniedQueries>();
    }
};

class TNoRpcFixture : public TCliTestFixture {
    void AddServices() override {
        // Route every RPC, including discovery, to the failing generic service.
    }
};

} // namespace

Y_UNIT_TEST_SUITE(RelativePathCompatibility) {
    Y_UNIT_TEST_F(ShellCompletionListsSelectedDatabasePaths, TCliTestFixture) {
        for (const auto& [database, prefix, listed] : {
                 std::tuple<TString, TString, TString>{GetDatabase(), "", GetDatabase()},
                 {GetDatabase(), "child/", GetDatabase() + "/child"},
                 {"tenant", "", "."}, {"tenant", "child/", "child"}, {"", "", ""}, {"", "child/", "/child"}}) {
            Service<TSchemeImpl>().ExpectedDatabase = database;
            Service<TSchemeImpl>().ExpectListDirectory(listed).ExpectChild(listed, "orders", Ydb::Scheme::Entry::TABLE);
            const auto output = RunCli({"-e", GetEndpoint(), "-d", database, "scheme", "ls", prefix,
                "---CUSTOM-COMPLETION---", "SchemePathCompleterTable", "7", prefix, ""});
            UNIT_ASSERT_STRING_CONTAINS(output, prefix + "\n/\n" + prefix + "orders\n");
        }
    }

    Y_UNIT_TEST_F(InferenceKeepsRelativeDirectoryNames, TInferenceFixture) {
        const auto csv = EnvFile("key,name\n1,value\n", "input.csv");
        for (const TString& database : {GetDatabase(), TString("tenant"), TString{}}) {
            const auto output = RunCli({"-d", database, "tools", "infer", "csv", csv, "--header", "--path", "tenant/orders"});
            UNIT_ASSERT_STRING_CONTAINS(output, "CREATE TABLE `tenant/orders`");
        }
        const auto output = RunCli({"-d", GetDatabase(), "tools", "infer", "csv", csv, "--header", "--path", GetDatabase() + "/orders"});
        UNIT_ASSERT_STRING_CONTAINS(output, "CREATE TABLE `" + GetDatabase() + "/orders`");
        for (const TString& database : {GetDatabase(), TString("tenant")}) {
            TString error;
            ExpectFail();
            RunCli({"-e", GetEndpoint(), "-d", database, "tools", "infer", "csv", csv,
                "--header", "--path", "tenant/orders", "--execute"}, {}, {}, &error);
            UNIT_ASSERT_STRING_CONTAINS(error, "CREATE TABLE `tenant/orders`");
            UNIT_ASSERT_STRING_CONTAINS(error, "UNAUTHORIZED");
        }
        TString error;
        ExpectFail();
        RunCli({"-e", GetEndpoint(), "-d", GetDatabase(), "tools", "infer", "csv", csv,
            "--header", "--path", GetDatabase() + "/orders", "--execute"}, {}, {}, &error);
        UNIT_ASSERT_STRING_CONTAINS(error, "CREATE TABLE orders (");
        UNIT_ASSERT_STRING_CONTAINS(error, "UNAUTHORIZED");
    }

    Y_UNIT_TEST_F(WorkloadsRequireAbsoluteDatabase, TCliTestFixture) {
        for (const auto& command : {TList<TString>{"kv", "init", "--path", "bench", "--clear"},
                                   TList<TString>{"topic", "clean", "--topic", "events"}}) {
            TList<TString> args = {"-e", GetEndpoint(), "-d", "tenant", "workload"};
            args.insert(args.end(), command.begin(), command.end());
            ExpectFail();
            RunCli(args);
        }
    }

    Y_UNIT_TEST_F(WorkloadCleanupRejectsDotTargets, TCliTestFixture) {
        for (const TString path : {".", "./", "bench/."}) {
            ExpectFail();
            RunCli({"-e", GetEndpoint(), "-d", GetDatabase(), "workload", "kv", "clean", "--path", path, "--dry-run"});
        }
        for (const TString path : {"bench/./", "bench/.//"}) {
            ExpectFail();
            RunCli({"-e", GetEndpoint(), "-d", GetDatabase(),
                "workload", "fulltext", "--path", path, "init", "--clear", "--dry-run"});
        }
    }

    Y_UNIT_TEST_F(WorkloadCleanupPreservesExplicitTargets, TCliTestFixture) {
        const auto directory = RunCli({"-e", GetEndpoint(), "-d", GetDatabase(),
            "workload", "query", "--path", "bench", "clean", "--dry-run"});
        UNIT_ASSERT_STRING_CONTAINS(directory, "Remove " + GetDatabase() + "/bench\n");

        const auto fulltext = RunCli({"-e", GetEndpoint(), "-d", GetDatabase(),
            "workload", "fulltext", "--path", "bench/docs.v1", "init", "--clear", "--dry-run"});
        const auto table = GetDatabase() + "/bench/docs.v1";
        UNIT_ASSERT_STRING_CONTAINS(fulltext, "Remove " + table + "\n");
        UNIT_ASSERT_STRING_CONTAINS(fulltext, "CREATE TABLE `" + table + "`");
    }

    Y_UNIT_TEST(WorkloadCleanupRemovesOnlySelectedPaths) {
        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(GetYdbEndpoint()).SetDatabase(GetYdbDatabase()));
        NYdb::NScheme::TSchemeClient scheme(driver);
        RunYdb({}, {"scheme", "mkdir", "coverage_cleanup_sentinel"});
        for (const auto& [target, path] : {
                 std::pair<TString, TString>{"coverage_cleanup/table", "coverage_cleanup/table"},
                 {"coverage_cleanup_dot", "./coverage_cleanup_dot"}}) {
            RunYdb({}, {"workload", "kv", "init", "--path", target, "--init-upserts=0"});
            RunYdb({}, {"scheme", "describe", target});
            RunYdb({}, {"workload", "kv", "clean", "--path", path});
            UNIT_ASSERT_VALUES_EQUAL(scheme.DescribePath(GetYdbDatabase() + "/" + target).GetValueSync().GetStatus(),
                NYdb::EStatus::SCHEME_ERROR);
        }
        UNIT_ASSERT_VALUES_EQUAL(scheme.DescribePath(GetYdbDatabase() + "/coverage_cleanup").GetValueSync().GetStatus(),
            NYdb::EStatus::SCHEME_ERROR);
        RunYdb({}, {"scheme", "rmdir", "coverage_cleanup_sentinel"});
    }

    Y_UNIT_TEST_F(BackupCommandsRequireAbsoluteDatabase, TNoRpcFixture) {
        const auto metadata = EnvHomeFile(std::string("backup/") + NYdb::NDump::NFiles::Database().FileName,
            "path: \"/test_database/Root\" resources {}");
        const auto input = TFsPath(metadata).Parent().GetPath();
        const auto output = TFsPath(input).Parent().Child("output").GetPath();
        for (const auto& command : {TList<TString>{"tools", "dump", "-o", output, "-p", "."},
                                   TList<TString>{"tools", "restore", "-i", input, "-p", ".", "--replace"},
                                   TList<TString>{"admin", "database", "dump", "-o", output},
                                   TList<TString>{"admin", "database", "restore", "-i", input}}) {
            TList<TString> args = {"-e", GetEndpoint(), "-d", "Root", "-y"};
            args.insert(args.end(), command.begin(), command.end());
            TString error;
            ExpectFail();
            RunCli(args, {}, {}, &error);
            UNIT_ASSERT_STRING_CONTAINS(error, "require an absolute database path");
        }
    }

    Y_UNIT_TEST_F(ClusterRootRemovalRejectedBeforeRpc, TNoRpcFixture) {
        for (const TString path : {"/", "//", "/./"}) {
            TString error;
            ExpectFail();
            RunCli({"-e", GetEndpoint(), "-d", "tenant", "scheme", "rmdir", "-rf", path}, {}, {}, &error);
            UNIT_ASSERT_STRING_CONTAINS(error, "Cannot remove the cluster root");
        }
    }

    Y_UNIT_TEST_F(RelativeDirectoryRemovalReportsLookupErrors, TCliTestFixture) {
        Service<TSchemeImpl>().ExpectedDatabase = "tenant";
        Service<TSchemeImpl>().ListDirectoryStatus = Ydb::StatusIds::UNAUTHORIZED;
        Service<TSchemeImpl>().ExpectListDirectory("directory");
        TString error;
        ExpectFail();
        RunCli({"-e", GetEndpoint(), "-d", "tenant", "scheme", "rmdir", "-rf", "directory"}, {}, {}, &error);
        UNIT_ASSERT_STRING_CONTAINS(error, "UNAUTHORIZED");
    }
}
