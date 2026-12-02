#include "ydb_common_ut.h"
#include "ydb_relative_database_ut.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NYdb;
using namespace NYdb::NScheme;

namespace {

TDriver MakeDriver(ui16 port, const TString& database) {
    return TDriver(TDriverConfig()
        .SetEndpoint(TStringBuilder() << "localhost:" << port)
        .SetDatabase(database)
        .SetDiscoveryMode(EDiscoveryMode::Sync));
}

TSchemeEntry Describe(TDriver& driver, const TString& path) {
    const auto result = TSchemeClient(driver).DescribePath(path).GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    return result.GetEntry();
}

ui64 Version(TDriver& driver, const TString& path) {
    const auto entry = Describe(driver, path);
    UNIT_ASSERT_C(entry.Version, path);
    return *entry.Version;
}

void CreateTable(TDriver& driver, const TString& path) {
    NYdb::NTable::TTableClient client(driver);
    const auto result = client.RetryOperationSync([&](NYdb::NTable::TSession session) {
        return session.ExecuteSchemeQuery(TStringBuilder()
            << "CREATE TABLE `" << path << "` (Key Uint64, Value Utf8, PRIMARY KEY (Key));").GetValueSync();
    });
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

void AssertChildrenHaveNoVersion(TDriver& driver, const TString& path) {
    const auto result = TSchemeClient(driver).ListDirectory(path).GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    UNIT_ASSERT(!result.GetChildren().empty());
    for (const auto& child : result.GetChildren()) {
        UNIT_ASSERT_C(!child.Version, child.Name);
    }
}

} // namespace

Y_UNIT_TEST_SUITE(YdbSchemeEntryVersion) {

    Y_UNIT_TEST(RootDatabase) {
        TKikimrWithGrpcAndRootSchema server;
        auto driver = MakeDriver(server.GetPort(), "/Root");

        const auto root = Describe(driver, "/Root");
        UNIT_ASSERT_EQUAL(root.Type, ESchemeEntryType::Directory);
        UNIT_ASSERT(root.Version);

        CreateTable(driver, "/Root/table");
        const ui64 afterTable = Version(driver, "/Root");
        UNIT_ASSERT_GT(afterTable, *root.Version);

        const auto mkdir = TSchemeClient(driver).MakeDirectory("/Root/dir").GetValueSync();
        UNIT_ASSERT_C(mkdir.IsSuccess(), mkdir.GetIssues().ToString());
        UNIT_ASSERT(!Describe(driver, "/Root/dir").Version);
        UNIT_ASSERT(!Describe(driver, "/Root/table").Version);
        UNIT_ASSERT_GT(Version(driver, "/Root"), afterTable);

        AssertChildrenHaveNoVersion(driver, "/Root");
    }

    Y_UNIT_TEST(TenantDatabase) {
        const TString database = "/Root/mydb";
        TRelativeDatabaseFixture fixture(database);
        auto tenant = fixture.CreateDriver(database);
        auto root = MakeDriver(fixture.Server.GetPort(), "/Root");

        const auto entry = Describe(tenant, database);
        UNIT_ASSERT_EQUAL(entry.Type, ESchemeEntryType::SubDomain);
        UNIT_ASSERT(entry.Version);
        const ui64 rootBefore = Version(root, "/Root");

        CreateTable(tenant, database + "/table");
        const ui64 after = Version(tenant, database);
        UNIT_ASSERT_GT(after, *entry.Version);
        // the database's own SchemeShard answers, whichever database the client is in
        UNIT_ASSERT_VALUES_EQUAL(Version(root, database), after);
        UNIT_ASSERT_VALUES_EQUAL(Version(root, "/Root"), rootBefore);

        UNIT_ASSERT(!Describe(tenant, database + "/table").Version);
        AssertChildrenHaveNoVersion(tenant, database);
    }
}
