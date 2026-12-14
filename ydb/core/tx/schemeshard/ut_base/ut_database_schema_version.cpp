#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/tx.h>
#include <ydb/library/aclib/aclib.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

ui64 SchemaVersion(TTestActorRuntime& runtime, ui64 schemeShard = TTestTxConfig::SchemeShard, const TString& path = "/MyRoot") {
    const auto describe = DescribePath(runtime, schemeShard, path);
    const auto& domain = describe.GetPathDescription().GetDomainDescription();
    UNIT_ASSERT_C(domain.HasDatabaseSchemaVersion(), describe.ShortDebugString());
    return domain.GetDatabaseSchemaVersion();
}

// A tenant SchemeShard runs operations of its own right after it starts.
ui64 WaitStableSchemaVersion(TTestActorRuntime& runtime, TTestEnv& env, ui64 schemeShard, const TString& path) {
    for (ui64 seen = SchemaVersion(runtime, schemeShard, path);;) {
        env.SimulateSleep(runtime, TDuration::Seconds(1));
        const ui64 now = SchemaVersion(runtime, schemeShard, path);
        if (now == seen) {
            return now;
        }
        seen = now;
    }
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TSchemeShardDatabaseSchemaVersion) {

    Y_UNIT_TEST(GrowsAtEveryVisibleStep) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const ui64 initial = SchemaVersion(runtime);

        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plan(runtime);

        TestMkDir(runtime, ++txId, "/MyRoot", "dir");
        UNIT_ASSERT(!plan.empty());
        TestDescribeResult(DescribePath(runtime, "/MyRoot/dir"), {NLs::PathExist});
        const ui64 accepted = SchemaVersion(runtime);
        UNIT_ASSERT_GT(accepted, initial);

        plan.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_GT(SchemaVersion(runtime), accepted);
    }

    void DropMovesItBeforeCompletion(bool disablePublicationsOfDropping) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TControlBoard::SetValue(disablePublicationsOfDropping, runtime.GetAppData().Icb->SchemeShardControls.DisablePublicationsOfDropping);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const auto listed = [&] {
            return DescribePath(runtime, "/MyRoot/table").GetStatus() == NKikimrScheme::StatusSuccess;
        };

        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plan(runtime);
        TestDropTable(runtime, ++txId, "/MyRoot", "table");
        runtime.WaitFor("plan", [&] { return !plan.empty(); });
        UNIT_ASSERT(listed());
        const ui64 whileListed = SchemaVersion(runtime);

        // the drop cannot complete until the shard reports
        TBlockEvents<TEvDataShard::TEvSchemaChanged> schemaChanged(runtime);
        plan.Stop().Unblock();

        for (ui32 i = 0; i < 100 && listed(); ++i) {
            env.SimulateSleep(runtime, TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT(!listed());
        const ui64 whenGone = SchemaVersion(runtime);
        UNIT_ASSERT_GT(whenGone, whileListed);

        runtime.WaitFor("schema changed", [&] { return !schemaChanged.empty(); });
        schemaChanged.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_GT(SchemaVersion(runtime), whenGone);
    }

    Y_UNIT_TEST(DropMovesItBeforeCompletion) {
        DropMovesItBeforeCompletion(false);
    }

    Y_UNIT_TEST(DropMovesItBeforeCompletionWithoutPublications) {
        DropMovesItBeforeCompletion(true);
    }

    Y_UNIT_TEST(AccessChangesKeepIt) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "dir");
        env.TestWaitNotification(runtime, txId);
        const ui64 before = SchemaVersion(runtime);

        NACLib::TDiffACL diffACL;
        diffACL.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "user0@staff");
        TestModifyACL(runtime, ++txId, "/MyRoot", "dir", diffACL.SerializeAsString(), TString());
        TestModifyACL(runtime, ++txId, "/MyRoot", "dir", TString(), "user0@staff");
        CreateAlterLoginCreateUser(runtime, ++txId, "/MyRoot", "user1", MakeTestPasswordHashes("password1").HashedPassword);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/dir"), {NLs::HasOwner("user0@staff")});
        UNIT_ASSERT_VALUES_EQUAL(SchemaVersion(runtime), before);
    }

    Y_UNIT_TEST(UserAttrsKeepIt) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "dir");
        env.TestWaitNotification(runtime, txId);
        const ui64 before = SchemaVersion(runtime);

        TestUserAttrs(runtime, ++txId, "/MyRoot", "dir", AlterUserAttrs({{"AttrA1", "ValA1"}}));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/dir"), {NLs::UserAttrsEqual({{"AttrA1", "ValA1"}})});
        UNIT_ASSERT_VALUES_EQUAL(SchemaVersion(runtime), before);
    }

    Y_UNIT_TEST(RolledBackProposeKeepsIt) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TControlWrapper maxCommitRedoMB;
        TControlBoard::RegisterSharedControl(maxCommitRedoMB, runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        maxCommitRedoMB.Reset(200, 1, 4096);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const ui64 before = SchemaVersion(runtime);

        maxCommitRedoMB = 1;
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "table-copy", "/MyRoot/table");
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusSchemeError, "local tx commit redo size"}});
        UNIT_ASSERT_VALUES_EQUAL(SchemaVersion(runtime), before);
    }

    Y_UNIT_TEST(RejectedProposeKeepsIt) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "dir");
        env.TestWaitNotification(runtime, txId);
        const ui64 before = SchemaVersion(runtime);

        TestMkDir(runtime, ++txId, "/MyRoot", "dir", {NKikimrScheme::StatusAlreadyExists});
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(SchemaVersion(runtime), before);
    }

    Y_UNIT_TEST(SurvivesReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "dir");
        env.TestWaitNotification(runtime, txId);
        const ui64 before = SchemaVersion(runtime);
        UNIT_ASSERT_GT(before, 0);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        UNIT_ASSERT_VALUES_EQUAL(SchemaVersion(runtime), before);
    }

    Y_UNIT_TEST(SplitKeepsIt) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "Key" Type: "Utf8" }
            Columns { Name: "Value" Type: "Utf8" }
            KeyColumnNames: ["Key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const ui64 before = SchemaVersion(runtime);

        TestSplitTable(runtime, ++txId, "/MyRoot/Table", TStringBuilder()
            << "SourceTabletId: " << TTestTxConfig::FakeHiveTablets
            << R"( SplitBoundary { KeyPrefix { Tuple { Optional { Text: "A" } } } })");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(SchemaVersion(runtime), before);
    }

    Y_UNIT_TEST(TenantSchemeShardHasItsOwn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId, "/MyRoot", R"(Name: "USER_0")");
        TestAlterExtSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "USER_0"
            StoragePools { Name: "pool-1" Kind: "pool-kind-1" }
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            ExternalSchemeShard: true
        )");
        env.TestWaitNotification(runtime, {txId, txId - 1});

        ui64 tenantSchemeShard = 0;
        const auto parentView = DescribePath(runtime, "/MyRoot/USER_0");
        TestDescribeResult(parentView, {NLs::PathExist, NLs::ExtractTenantSchemeshard(&tenantSchemeShard)});
        UNIT_ASSERT(!parentView.GetPathDescription().GetDomainDescription().HasDatabaseSchemaVersion());

        const ui64 rootBefore = SchemaVersion(runtime);
        const ui64 tenantBefore = WaitStableSchemaVersion(runtime, env, tenantSchemeShard, "/MyRoot/USER_0");

        TestMkDir(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", "dir");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        const ui64 tenantAfter = SchemaVersion(runtime, tenantSchemeShard, "/MyRoot/USER_0");
        UNIT_ASSERT_GT(tenantAfter, tenantBefore);
        UNIT_ASSERT_VALUES_EQUAL(SchemaVersion(runtime), rootBefore);

        // attributes the parent pushes into the tenant move neither counter
        TestUserAttrs(runtime, ++txId, "/MyRoot", "USER_0", AlterUserAttrs({{"user__attr_1", "value"}}));
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
            {NLs::UserAttrsEqual({{"user__attr_1", "value"}})});
        UNIT_ASSERT_VALUES_EQUAL(SchemaVersion(runtime, tenantSchemeShard, "/MyRoot/USER_0"), tenantAfter);
        UNIT_ASSERT_VALUES_EQUAL(SchemaVersion(runtime), rootBefore);
    }

    Y_UNIT_TEST(OnlyTheDatabaseRootHasIt) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "dir");
        TestCreateTable(runtime, ++txId, "/MyRoot/dir", R"(
            Name: "table"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        TestCreateExtSubDomain(runtime, ++txId, "/MyRoot", R"(Name: "USER_0")");
        TestAlterExtSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "USER_0"
            StoragePools { Name: "pool-1" Kind: "pool-kind-1" }
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            ExternalSchemeShard: true
        )");
        env.TestWaitNotification(runtime, {txId, txId - 1, txId - 2, txId - 3});

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {NLs::ExtractTenantSchemeshard(&tenantSchemeShard)});
        TestMkDir(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", "dir");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        SchemaVersion(runtime);
        SchemaVersion(runtime, tenantSchemeShard, "/MyRoot/USER_0");

        const auto hasNone = [&](ui64 schemeShard, const TString& path) {
            const auto describe = DescribePath(runtime, schemeShard, path);
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), NKikimrScheme::StatusSuccess, path);
            UNIT_ASSERT_C(!describe.GetPathDescription().GetDomainDescription().HasDatabaseSchemaVersion(), path);
        };
        hasNone(TTestTxConfig::SchemeShard, "/MyRoot/dir");
        hasNone(TTestTxConfig::SchemeShard, "/MyRoot/dir/table");
        // the parent SchemeShard does not know the tenant database's counter
        hasNone(TTestTxConfig::SchemeShard, "/MyRoot/USER_0");
        hasNone(tenantSchemeShard, "/MyRoot/USER_0/dir");
    }
}
