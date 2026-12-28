#include "mock_env.h"
#include "mock_table.h"

#include <util/string/split.h>

#include <library/cpp/testing/common/env.h>
#include <library/cpp/testing/unittest/registar.h>

#include <ydb/public/lib/ydb_cli/dump/dump.h>
#include <ydb/public/lib/ydb_cli/dump/files/files.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/coordination/coordination.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/rate_limiter/rate_limiter.h>

#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/api/grpc/ydb_cms_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_import_v1.grpc.pb.h>

#include <util/stream/file.h>
#include <util/string/cast.h>
#include <util/string/printf.h>

#include <google/protobuf/text_format.h>

#include <atomic>
#include <set>

namespace {

class TDatabaseRestoreScheme : public TSchemeImpl {
public:
    grpc::Status DescribePath(grpc::ServerContext*, const Ydb::Scheme::DescribePathRequest* request, Ydb::Scheme::DescribePathResponse* response) override {
        CHECK_EXP(request->path() == Destination, "Incorrect restore destination: " << request->path());
        Ydb::Scheme::DescribePathResult result;
        result.mutable_self()->set_name(Destination);
        result.mutable_self()->set_type(Ydb::Scheme::Entry::DIRECTORY);
        response->mutable_operation()->set_ready(true);
        response->mutable_operation()->set_status(Ydb::StatusIds::SUCCESS);
        response->mutable_operation()->mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }

    grpc::Status ModifyPermissions(grpc::ServerContext* context, const Ydb::Scheme::ModifyPermissionsRequest* request, Ydb::Scheme::ModifyPermissionsResponse* response) override {
        ++PermissionsCalls;
        CHECK_EXP(request->path() == Target, "Incorrect ACL target: " << request->path());
        CheckClientMetadata(context, "x-ydb-database", Target);
        response->mutable_operation()->set_ready(true);
        response->mutable_operation()->set_status(Ydb::StatusIds::SUCCESS);
        return grpc::Status::OK;
    }

    grpc::Status MakeDirectory(grpc::ServerContext* context, const Ydb::Scheme::MakeDirectoryRequest* request, Ydb::Scheme::MakeDirectoryResponse* response) override {
        ++ContentCalls;
        CHECK_EXP(request->path() == Target + "/orders", "Incorrect content target: " << request->path());
        CheckClientMetadata(context, "x-ydb-database", Target);
        response->mutable_operation()->set_ready(true);
        response->mutable_operation()->set_status(Ydb::StatusIds::SUCCESS);
        return grpc::Status::OK;
    }

    TString Destination = "/";
    TString Target = TEST_DATABASE + "/tenant";
    std::atomic<size_t> PermissionsCalls{0};
    std::atomic<size_t> ContentCalls{0};
};

class TDatabaseRestoreCms : public TMockGrpcServiceBase<Ydb::Cms::V1::CmsService::Service> {
public:
    grpc::Status CreateDatabase(grpc::ServerContext*, const Ydb::Cms::CreateDatabaseRequest* request, Ydb::Cms::CreateDatabaseResponse* response) override {
        CHECK_EXP(request->path() == TEST_DATABASE + "/tenant", "Incorrect database target: " << request->path());
        response->mutable_operation()->set_ready(true);
        response->mutable_operation()->set_status(Ydb::StatusIds::ALREADY_EXISTS);
        return grpc::Status::OK;
    }
};

class TSplitTable : public TMockTableService {
public:
    grpc::Status CreateTable(grpc::ServerContext*, const Ydb::Table::CreateTableRequest* request, Ydb::Table::CreateTableResponse* response) override {
        Schema.mutable_columns()->CopyFrom(request->columns());
        Schema.mutable_primary_key()->CopyFrom(request->primary_key());
        response->mutable_operation()->set_ready(true);
        response->mutable_operation()->set_status(Ydb::StatusIds::SUCCESS);
        return grpc::Status::OK;
    }

    grpc::Status DescribeTable(grpc::ServerContext*, const Ydb::Table::DescribeTableRequest*, Ydb::Table::DescribeTableResponse* response) override {
        auto result = Schema;
        if (Split) {
            auto* bound = result.add_shard_key_bounds();
            bound->mutable_type()->mutable_tuple_type()->add_elements()->set_type_id(Ydb::Type::UINT64);
            bound->mutable_value()->add_items()->set_uint64_value(10);
        }
        FillOperation(response, result);
        return grpc::Status::OK;
    }

    std::atomic<bool> Split{false};
    Ydb::Table::DescribeTableResult Schema;
};

class TSplitImport : public TMockGrpcServiceBase<Ydb::Import::V1::ImportService::Service> {
public:
    explicit TSplitImport(TSplitTable& table)
        : Table(table)
    {}

    grpc::Status ImportData(grpc::ServerContext*, const Ydb::Import::ImportDataRequest* request, Ydb::Import::ImportDataResponse* response) override {
        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        if (!Table.Split.exchange(true)) {
            Rejected = request->data();
            operation->set_status(Ydb::StatusIds::PRECONDITION_FAILED);
        } else {
            Accepted.insert(request->data());
            operation->set_status(Ydb::StatusIds::SUCCESS);
            operation->mutable_result()->PackFrom(Ydb::Import::ImportDataResult{});
        }
        return grpc::Status::OK;
    }

    TSplitTable& Table;
    TString Rejected;
    std::multiset<TString> Accepted;
};

class TDatabaseRestoreFixture : public TCliTestFixture {
    void AddServices() override {
        AddService<TDiscoveryImpl>("localhost", FromString<ui16>(TStringBuf(GetAddress()).RNextTok(':')));
        AddService<TDatabaseRestoreScheme>();
        AddService<TDatabaseRestoreCms>();
        AddService<TSplitImport>(*AddService<TSplitTable>());
    }
};

} // namespace

Y_UNIT_TEST_SUITE(YdbDump) {

Y_UNIT_TEST_F(DumpRejectsEmptyAndParentPaths, TCliTestFixture) {
    NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(GetAddress()).SetDatabase(TEST_DATABASE));
    NYdb::NDump::TClient client(driver);
    TTempDir temp;
    const auto output = TFsPath(temp.Name()).Child("dump");
    for (const TString path : {"", "..", "../other", "dir/..", "dir/../other", "/Root/tenant/.."}) {
        const auto result = client.Dump(path, output.GetPath(), NYdb::NDump::TDumpSettings().Database(TEST_DATABASE));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::BAD_REQUEST, path);
        UNIT_ASSERT(!output.Exists());
    }
}

Y_UNIT_TEST_F(DumpPreservesEmptyDatabaseSourceAndExclusions, TCliTestFixture) {
    NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(GetAddress()).SetDatabase(TEST_DATABASE));
    NYdb::NDump::TClient client(driver);
    const TString table = TEST_DATABASE + "/orders";
    struct TCase {
        TString Source;
        TString ListPath;
        TString Pattern;
    };
    for (const TCase& c : TVector<TCase>{
        {table, table, "^" + TString(TStringBuf(table).SubStr(1)) + "$"},
        {TEST_DATABASE, TEST_DATABASE, "^" + TString(TStringBuf(table).SubStr(1)) + "$"},
        {"/" + table, table, "^" + table + "$"},
        {"/./orders", "/orders", "^orders$"},
        {"/./", TEST_DATABASE, R"(^\./orders$)"},
        {"//./", "/", "^/orders$"},
    }) {
        auto& scheme = Service<TSchemeImpl>();
        scheme.ClearExpectations();
        if (c.ListPath == TEST_DATABASE || c.ListPath == "/") {
            scheme.ExpectChild(c.ListPath, "orders", Ydb::Scheme::Entry::TABLE);
        } else {
            scheme.ExpectListDirectory(c.ListPath, Ydb::Scheme::Entry::TABLE);
        }
        TTempDir dump;
        const auto result = client.Dump(c.Source, dump.Name(),
            NYdb::NDump::TDumpSettings().SchemaOnly(true).ExclusionPatterns({TRegExMatch(c.Pattern)}));
        UNIT_ASSERT_C(result.IsSuccess(), c.Source << ": " << result.GetIssues().ToString());
        UNIT_ASSERT(!TFsPath(dump.Name()).Child("orders").Exists());
        CheckExpectations();
    }
}

Y_UNIT_TEST_F(RestoreEmptyDirectoryToRoot, TDatabaseRestoreFixture) {
    Service<TDatabaseRestoreScheme>().ExpectListDirectory("/");
    NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(GetAddress()).SetDatabase(TEST_DATABASE));
    NYdb::NDump::TClient client(driver);
    TTempDir dump;
    UNIT_ASSERT_VALUES_EQUAL(client.Restore(dump.Name(), "/", NYdb::NDump::TRestoreSettings().DryRun(true)).GetStatus(),
        NYdb::EStatus::SUCCESS);
    CheckExpectations();
}

Y_UNIT_TEST_F(RestoreAfterPartitionSplit, TDatabaseRestoreFixture) {
    using namespace NYdb::NDump;
    auto& scheme = Service<TDatabaseRestoreScheme>();
    scheme.Destination = TEST_DATABASE;
    scheme.ExpectListDirectory(TEST_DATABASE);
    NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(GetAddress()).SetDatabase(TEST_DATABASE));
    TClient client(driver);
    TTempDir dump;
    const auto table = TFsPath(dump.Name()).Child("orders");
    table.MkDirs();
    TFileOutput(table.Child(NFiles::TableScheme().FileName)).Write(R"(
        columns { name: "id" type { type_id: UINT64 } not_null: true }
        primary_key: "id"
    )");
    TFileOutput(table.Child("data_00.csv")).Write("11\n1\n10\n9\n");

    // The first upload races with a shard split. Retry each new range exactly once.
    const auto result = client.Restore(dump.Name(), TEST_DATABASE, TRestoreSettings()
        .Mode(TRestoreSettings::EMode::ImportData).MaxInFlight(1).RestoreACL(false).RestoreIndexes(false));
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    CheckExpectations();
    const auto& upload = Service<TSplitImport>();
    UNIT_ASSERT_VALUES_EQUAL(upload.Rejected, "1\n9\n10\n11\n");
    const std::multiset<TString> expected = {"1\n9\n", "10\n11\n"};
    UNIT_ASSERT(upload.Accepted == expected);
}

Y_UNIT_TEST_F(DatabaseRestoreUsesOneTarget, TDatabaseRestoreFixture) {
    using namespace NYdb::NDump;
    TTempDir dump;
    const TFsPath path(dump.Name());
    for (const auto* file : {&NFiles::CreateUser(), &NFiles::CreateGroup(), &NFiles::AlterGroup(), &NFiles::Permissions()}) {
        TFileOutput(path.Child(file->FileName)).Write("");
    }
    TFileOutput(path.Child(NFiles::Database().FileName)).Write(Sprintf("path: \"%s/tenant\" resources {}", TEST_DATABASE.c_str()));
    path.Child("orders").MkDirs();
    TFileOutput(path.Child("orders").Child(NFiles::Empty().FileName)).Write("");

    for (const bool relative : {false, true}) {
        for (const bool withContent : {false, true}) {
            auto& scheme = Service<TDatabaseRestoreScheme>();
            scheme.ClearExpectations();
            scheme.PermissionsCalls = scheme.ContentCalls = 0;
            const TString database = relative ? "tenant" : scheme.Target;
            const TString sourceDatabase = TEST_DATABASE + "/source";
            scheme.ExpectedDatabase = sourceDatabase;
            scheme.ExpectListDirectory("/").ExpectChild("/", TString(TStringBuf(TEST_DATABASE).SubStr(1)), Ydb::Scheme::Entry::DATABASE);
            NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(GetAddress()).SetDatabase(sourceDatabase));
            TClient client(driver);
            const auto result = client.RestoreDatabase(path.GetPath(), TRestoreDatabaseSettings().Database(database).WithContent(withContent));
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(scheme.PermissionsCalls.load(), 1);
            UNIT_ASSERT_VALUES_EQUAL(scheme.ContentCalls.load(), withContent ? 1 : 0);
            CheckExpectations();
        }
    }
}

Y_UNIT_TEST_F(RestorePropagatesRootLookupError, TCliTestFixture) {
    Service<TSchemeImpl>().ExpectedDatabase = "tenant";
    Service<TSchemeImpl>().ListDirectoryStatus = Ydb::StatusIds::UNAUTHORIZED;
    Service<TSchemeImpl>().ExpectListDirectory("/");
    NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(GetAddress()).SetDatabase("tenant"));
    NYdb::NDump::TClient client(driver);
    UNIT_ASSERT_VALUES_EQUAL(client.Restore("unused", "relative").GetStatus(), NYdb::EStatus::UNAUTHORIZED);
    CheckExpectations();
}

Y_UNIT_TEST(NotNullTypeDump) {
    const char* tableName = "TableWithNotNullTypeForDump";
    RunYdb({"-v", "yql", "-s",
        Sprintf(R"(CREATE TABLE %s (
            k Uint32 NOT NULL,
            v String NOT NULL,
            ov String,
            PRIMARY KEY(k));
        )", tableName)},
        TList<TString>());

    const auto dumpPath = GetOutputPath() / "dump";
    RunYdb({"-v", "tools", "dump", "--scheme-only", "--output", dumpPath.GetPath()}, TList<TString>());

    struct TFlags {
        const bool HasNullFlag;
        const bool IsOptionalType;
    };

    TVector<TFlags> column_flags;
    auto fillFlag = [&column_flags](const TString& str) {
        Ydb::Table::ColumnMeta meta;
        google::protobuf::TextFormat::ParseFromString(str, &meta);
        column_flags.emplace_back(TFlags{meta.has_not_null(), meta.type().has_optional_type()});
    };

    const auto output = TFileInput(dumpPath / tableName / "scheme.pb").ReadAll();
    const TString token = "columns {";
    size_t start = 0;
    while (true) {
        start = output.find(token, start);
        if (start != TString::npos) {
            int scope = 1;
            start += token.size();
            size_t pos = start;
            while (pos < output.size() && scope != 0) {
                if (output[pos] == '{') {
                    scope++;
                } else if (output[pos] == '}') {
                    scope--;
                }
                pos++;
            }
            Y_ABORT_UNLESS(pos > start);
            fillFlag(output.substr(start, pos - start - 1));
            start = pos;
        } else {
            break;
        }
    }

    // For compatibility reason we do not show not null flag
    UNIT_ASSERT_VALUES_EQUAL(column_flags.size(), 3);
    UNIT_ASSERT_VALUES_EQUAL(column_flags[0].HasNullFlag,    false);
    UNIT_ASSERT_VALUES_EQUAL(column_flags[0].IsOptionalType, false);
    UNIT_ASSERT_VALUES_EQUAL(column_flags[1].HasNullFlag,    false);
    UNIT_ASSERT_VALUES_EQUAL(column_flags[1].IsOptionalType, false);
    UNIT_ASSERT_VALUES_EQUAL(column_flags[2].HasNullFlag,    false);
    UNIT_ASSERT_VALUES_EQUAL(column_flags[2].IsOptionalType, true);

    NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(GetYdbEndpoint()).SetDatabase(GetYdbDatabase()));
    NYdb::NDump::TClient client(driver);
    UNIT_ASSERT_VALUES_EQUAL(client.Dump("/", (GetOutputPath() / "outside").GetPath(),
        NYdb::NDump::TDumpSettings().Database(GetYdbDatabase())).GetStatus(), NYdb::EStatus::INTERNAL_ERROR);
    RunYdb({"yql", "-s", Sprintf("UPSERT INTO %s (k, v, ov) VALUES (1u, 'value', NULL);", tableName)}, {});
    const auto expected = RunYdb({"yql", "-s", Sprintf("SELECT k, v, ov FROM %s;", tableName)}, {});
    for (const bool absolute : {false, true}) {
        const TString name = absolute ? "DumpAbsolute" : "DumpRelative";
        const auto tableDumpPath = GetOutputPath() / name;
        const TString source = absolute ? GetYdbDatabase() + "/" + tableName : TString(tableName);
        auto dumpResult = client.Dump(source, tableDumpPath.GetPath(),
            NYdb::NDump::TDumpSettings().Database(GetYdbDatabase()));
        UNIT_ASSERT_C(dumpResult.IsSuccess(), dumpResult.GetIssues().ToString());
        const TString destination = name + "Restored" + (absolute ? "/." : "/");
        auto restoreResult = client.Restore(tableDumpPath.GetPath(), destination);
        UNIT_ASSERT_C(restoreResult.IsSuccess(), restoreResult.GetIssues().ToString());
        auto schemaResult = client.Restore(tableDumpPath.GetPath(), destination, NYdb::NDump::TRestoreSettings().DryRun(true));
        UNIT_ASSERT_C(schemaResult.IsSuccess(), schemaResult.GetIssues().ToString());
        auto replaceResult = client.Restore(tableDumpPath.GetPath(), destination,
            NYdb::NDump::TRestoreSettings().Replace(true).VerifyExistence(true));
        UNIT_ASSERT_C(replaceResult.IsSuccess(), replaceResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(client.Restore(tableDumpPath.GetPath(), name + "Restored/../" + name + "Restored",
            NYdb::NDump::TRestoreSettings().Replace(true).VerifyExistence(true)).GetStatus(), NYdb::EStatus::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(
            RunYdb({"yql", "-s", Sprintf("SELECT k, v, ov FROM \\`%s/%sRestored/%s\\`;",
                GetYdbDatabase().c_str(), name.c_str(), tableName)}, {}),
            expected);
        const auto singleTableDump = tableDumpPath / tableName;
        const TString singleDestination = name + "SingleRestored/.";
        auto singleRestore = client.Restore(singleTableDump.GetPath(), singleDestination);
        UNIT_ASSERT_C(singleRestore.IsSuccess(), singleRestore.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(client.Restore(singleTableDump.GetPath(), singleDestination,
            NYdb::NDump::TRestoreSettings().Replace(true).VerifyExistence(true)).GetStatus(), NYdb::EStatus::BAD_REQUEST);
        const TString singleObjectDestination = GetYdbDatabase() + "/" + name + "SingleRestored/" + tableName;
        auto singleReplace = client.Restore(singleTableDump.GetPath(), singleObjectDestination,
            NYdb::NDump::TRestoreSettings().Replace(true).VerifyExistence(true));
        UNIT_ASSERT_C(singleReplace.IsSuccess(), singleReplace.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(
            RunYdb({"yql", "-s", Sprintf("SELECT k, v, ov FROM \\`%s/%sSingleRestored/%s\\`;",
                GetYdbDatabase().c_str(), name.c_str(), tableName)}, {}),
            expected);
        const TString missingDestination = GetYdbDatabase() + "/" + name + "MissingReplaced";
        UNIT_ASSERT_VALUES_EQUAL(client.Restore(singleTableDump.GetPath(), missingDestination,
            NYdb::NDump::TRestoreSettings().Replace(true).VerifyExistence(true)).GetStatus(), NYdb::EStatus::BAD_REQUEST);
        auto missingReplace = client.Restore(singleTableDump.GetPath(), missingDestination,
            NYdb::NDump::TRestoreSettings().Replace(true));
        UNIT_ASSERT_C(missingReplace.IsSuccess(), missingReplace.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(
            RunYdb({"yql", "-s", Sprintf("SELECT k, v, ov FROM \\`%s\\`;", missingDestination.c_str())}, {}),
            expected);
    }
    UNIT_ASSERT_VALUES_EQUAL(client.Restore(dumpPath.GetPath(), "").GetStatus(), NYdb::EStatus::BAD_REQUEST);
}

Y_UNIT_TEST(RestoreRateLimiterHierarchy) {
    NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(GetYdbEndpoint()).SetDatabase(GetYdbDatabase()));
    NYdb::NCoordination::TClient coordination(driver);
    NYdb::NRateLimiter::TRateLimiterClient limiter(driver);
    const TString source = GetYdbDatabase() + "/quota_source";
    const TString target = GetYdbDatabase() + "/quota_restored";
    RunYdb({"scheme", "mkdir", source}, {});
    const auto node = coordination.CreateNode(source + "/limits", NYdb::NCoordination::TCreateNodeSettings()
        .SessionGracePeriod(TDuration::Seconds(15))
        .SelfCheckPeriod(TDuration::Seconds(2))
        .RateLimiterCountersMode(NYdb::NCoordination::ERateLimiterCountersMode::DETAILED)).GetValueSync();
    UNIT_ASSERT_C(node.IsSuccess(), node.GetIssues().ToString());

    const std::pair<std::string, double> quotas[] = {{"checkout", 200}, {"checkout/refunds", 15}};
    for (const auto& [resource, rate] : quotas) {
        const auto status = limiter.CreateResource(source + "/limits", resource,
            NYdb::NRateLimiter::TCreateResourceSettings().MaxUnitsPerSecond(rate)).GetValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    }

    const auto backup = GetOutputPath() / "quotas";
    RunYdb({"tools", "dump", "--path", source, "--output", backup.GetPath()}, {});
    RunYdb({"tools", "restore", "--path", target, "--input", backup.GetPath()}, {});
    RunYdb({"tools", "restore", "--path", target, "--input", backup.GetPath(), "--dry-run"}, {});
    const auto description = RunYdb({"scheme", "describe", target + "/limits"}, {});
    UNIT_ASSERT_STRING_CONTAINS(description, "SessionGracePeriod: 15.000000s");
    UNIT_ASSERT_STRING_CONTAINS(description, "SelfCheckPeriod: 2.000000s");
    UNIT_ASSERT_STRING_CONTAINS(description, "RatelimiterCountersMode: DETAILED");
    for (const auto& [resource, rate] : quotas) {
        const auto restored = limiter.DescribeResource(target + "/limits", resource).GetValueSync();
        UNIT_ASSERT_C(restored.IsSuccess(), restored.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(restored.GetHierarchicalDrrProps().GetMaxUnitsPerSecond().value(), rate);
    }

    RunYdb({"scheme", "rmdir", "--recursive", "--force", target}, {});
    const auto removed = coordination.DescribeNode(target + "/limits").GetValueSync();
    UNIT_ASSERT_VALUES_EQUAL(removed.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
    UNIT_ASSERT_C(coordination.DescribeNode(source + "/limits").GetValueSync().IsSuccess(), source);
}

}
