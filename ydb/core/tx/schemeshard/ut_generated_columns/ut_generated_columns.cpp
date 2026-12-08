#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers_flags_n.h>

#include <util/string/printf.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

void EnableGeneratedColumns(TTestActorRuntime& runtime) {
    runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(true);
    runtime.GetAppData().FeatureFlags.SetEnableGeneratedVirtual(true);
    runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedVirtual(true);
}

void CreateTableWithVirtualColumn(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId, const TString& tableName,
    const TString& tableDescription, const TString& virtualColumn, bool alterAddColumn)
{
    const TString nameField = TStringBuilder() << "Name: \"" << tableName << "\"\n";
    TestCreateTable(runtime, ++txId, "/MyRoot", nameField + tableDescription + (alterAddColumn ? TString() : virtualColumn));
    env.TestWaitNotification(runtime, txId);
    if (alterAddColumn) {
        TestAlterTable(runtime, ++txId, "/MyRoot", nameField + virtualColumn);
        env.TestWaitNotification(runtime, txId);
    }
}

const NKikimrSchemeOp::TColumnDescription* FindColumn(const NKikimrScheme::TEvDescribeSchemeResult& describe, const TString& name) {
    const auto& table = describe.GetPathDescription().GetTable();
    for (const auto& column : table.GetColumns()) {
        if (column.GetName() == name) {
            return &column;
        }
    }
    return nullptr;
}

NKikimrSchemeOp::TTableDescription GetDataShardTableDescription(TTestActorRuntime& runtime, const TString& path) {
    auto describe = DescribePath(runtime, path, /* returnPartitioning */ true);
    const auto& partitions = describe.GetPathDescription().GetTablePartitions();
    UNIT_ASSERT_C(partitions.size() > 0, "no partitions for " << path);
    const ui64 datashardTabletId = partitions.Get(0).GetDatashardId();

    auto sender = runtime.AllocateEdgeActor();
    runtime.SendToPipe(datashardTabletId, sender, new TEvDataShard::TEvGetInfoRequest(), 0, GetPipeConfigWithRetries());

    TAutoPtr<IEventHandle> handle;
    auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetInfoResponse>(handle);

    const auto tableName = TStringBuf(path).RNextTok('/');
    for (const auto& table : response->Record.GetUserTables()) {
        if (table.GetName() == tableName) {
            return table.GetDescription();
        }
    }

    UNIT_FAIL("table " << path << " not found on datashard " << datashardTabletId);
    return {};
}

const NKikimrSchemeOp::TColumnDescription* FindDataShardColumn(
    const NKikimrSchemeOp::TTableDescription& description, const TString& name)
{
    for (const auto& column : description.GetColumns()) {
        if (column.GetName() == name) {
            return &column;
        }
    }
    return nullptr;
}

void CheckGeneratedColumn(const NKikimrScheme::TEvDescribeSchemeResult& describe, const TString& name, const TString& expectedExprText,
    bool expectedStored, const TVector<TString>& expectedDependencies)
{
    const auto* column = FindColumn(describe, name);
    UNIT_ASSERT_C(column, "column '" << name << "' not found in describe result: " << describe.ShortDebugString());

    UNIT_ASSERT_C(column->HasDefaultFromExpression(), "column '" << name << "' is not generated: " << column->ShortDebugString());

    const auto& generated = column->GetDefaultFromExpression();
    UNIT_ASSERT_VALUES_EQUAL(generated.GetExprText(), expectedExprText);
    UNIT_ASSERT_VALUES_EQUAL(generated.GetStored(), expectedStored);
    UNIT_ASSERT(generated.HasExprTextVersion());
    UNIT_ASSERT_VALUES_EQUAL(generated.GetExprTextVersion(), 1u);

    TVector<TString> dependencies(generated.GetDependencyColumnNames().begin(), generated.GetDependencyColumnNames().end());
    UNIT_ASSERT_VALUES_EQUAL_C(dependencies.size(), expectedDependencies.size(), "dependency mismatch: " << generated.ShortDebugString());
    for (size_t i = 0; i < expectedDependencies.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(dependencies[i], expectedDependencies[i]);
    }
}

}   // namespace

Y_UNIT_TEST_SUITE(TSchemeShardGeneratedColumnsTest) {
    Y_UNIT_TEST(CreateTableWithStoredGeneratedColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(describe, "sum",
            /* expr */ "a + b",
            /* stored */ true,
            /* dependencies */ { "a", "b" });

        // Non-generated columns keep no generated descriptor
        const auto* keyColumn = FindColumn(describe, "key");
        UNIT_ASSERT(keyColumn && !keyColumn->HasDefaultFromExpression());
    }

    Y_UNIT_TEST(CreateTableWithVirtualGeneratedColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "first" Type: "Utf8"   }
              Columns { Name: "last"  Type: "Utf8"   }
              Columns {
                  Name: "full"
                  Type: "Utf8"
                  DefaultFromExpression {
                      ExprText: "first || \" \" || last"
                      Stored: false
                      DependencyColumnNames: ["first", "last"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(describe, "full",
            /* expr */ "first || \" \" || last",
            /* stored */ false,
            /* dependencies */ { "first", "last" });
    }

    Y_UNIT_TEST_FLAG(VirtualColumnAbsentFromDataShard, AlterAddColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        CreateTableWithVirtualColumn(runtime, env, txId, "Table", R"(
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + 1"
                      Stored: true
                      DependencyColumnNames: ["a"]
                  }
              }
              KeyColumnNames: ["key"]
        )", R"(
              Columns {
                  Name: "diff"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a - 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
        )", AlterAddColumn);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(describe, "diff", "a - 1", /* expectedStored */ false, { "a" });

        const auto datashardSchema = GetDataShardTableDescription(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindDataShardColumn(datashardSchema, "key"));
        UNIT_ASSERT(FindDataShardColumn(datashardSchema, "a"));
        UNIT_ASSERT(FindDataShardColumn(datashardSchema, "sum"));
        UNIT_ASSERT_C(!FindDataShardColumn(datashardSchema, "diff"),
            "virtual generated column leaked into the datashard schema");
    }

    Y_UNIT_TEST_FLAG(DropVirtualColumnDoesNotReachDataShard, AlterAddColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        CreateTableWithVirtualColumn(runtime, env, txId, "Table", R"(
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              KeyColumnNames: ["key"]
        )", R"(
              Columns {
                  Name: "diff"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a - 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
        )", AlterAddColumn);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "diff" }
        )");
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "diff"));
        UNIT_ASSERT(!FindDataShardColumn(GetDataShardTableDescription(runtime, "/MyRoot/Table"), "diff"));

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "b" Type: "Int32" }
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(FindDataShardColumn(GetDataShardTableDescription(runtime, "/MyRoot/Table"), "b"));
    }

    Y_UNIT_TEST(CreateTableWithStoredSerialDependencyRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        TestCreateIndexedTable(runtime, 100, "/MyRoot", R"pb(
            TableDescription {
                Name: "Table"
                Columns { Name: "k" Type: "Int64" }
                Columns {
                    Name: "g"
                    Type: "Int64"
                    DefaultFromExpression { ExprText: "d * 10" Stored: true DependencyColumnNames: "d" }
                }
                Columns { Name: "d" Type: "Int64" DefaultFromSequence: "_serial_column_d" }
                KeyColumnNames: ["k"]
            }
            SequenceDescription { Name: "_serial_column_d" MinValue: 1 }
        )pb", {{NKikimrScheme::StatusPreconditionFailed, "STORED generated column 'g' cannot depend on Serial column 'd'"}});
    }

    Y_UNIT_TEST(GeneratedColumnSurvivesSchemeShardRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              Columns {
                  Name: "diff"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a - b"
                      Stored: false
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        auto checkSchema = [&]() {
            auto describe = DescribePath(runtime, "/MyRoot/Table");
            CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
            CheckGeneratedColumn(describe, "diff", "a - b", /* expectedStored */ false, { "a", "b" });
        };

        checkSchema();

        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        checkSchema();
    }

    Y_UNIT_TEST(DropDependencyColumnRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "a" }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "it is used by generated column 'sum'" } });

        // The table is untouched: both the dependency and the generated column remain
        auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(describe, "a"));
        CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
    }

    Y_UNIT_TEST(DropGeneratedColumnAllowed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "sum" }
        )");
        env.TestWaitNotification(runtime, txId);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(describe, "sum"));
        UNIT_ASSERT(FindColumn(describe, "a"));
        UNIT_ASSERT(FindColumn(describe, "b"));

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "a" }
        )");
        env.TestWaitNotification(runtime, txId);

        describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(describe, "sum"));
        UNIT_ASSERT(!FindColumn(describe, "a"));
        UNIT_ASSERT(FindColumn(describe, "b"));
    }

    Y_UNIT_TEST(AlterDependencyColumnSetNotNullRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "a" NotNull: true }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "Cannot set NotNull to true on column 'a'" } });

        // Schema untouched
        auto describe = DescribePath(runtime, "/MyRoot/Table");
        const auto* a = FindColumn(describe, "a");
        UNIT_ASSERT(a && !a->GetNotNull());
        CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
    }

    Y_UNIT_TEST(DropNotNullOnDependencyColumnRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableNotNullDataColumns(true));
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32" NotNull: true }
              Columns { Name: "b"   Type: "Int32" }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "a" NotNull: false }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "Can't change nullability of column 'a': it is used by generated column 'sum'" } });

        // Dependency stays NOT NULL, generated column intact
        auto describe = DescribePath(runtime, "/MyRoot/Table");
        const auto* a = FindColumn(describe, "a");
        UNIT_ASSERT(a && a->GetNotNull());
        CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
    }

    Y_UNIT_TEST(SetAndDropDefaultOnDependencyColumnAllowed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Set a literal default on the dependency column 'a'
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns {
                  Name: "a"
                  DefaultFromLiteral {
                      type { optional_type { item { type_id: INT32 } } }
                      value { items { int32_value: 42 } }
                  }
              }
        )");
        env.TestWaitNotification(runtime, txId);

        {
            auto describe = DescribePath(runtime, "/MyRoot/Table");
            const auto* a = FindColumn(describe, "a");
            UNIT_ASSERT(a && a->HasDefaultFromLiteral());
            // Generated column is unaffected
            CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
        }

        // Drop the default again
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "a" EmptyDefault: NULL_VALUE }
        )");
        env.TestWaitNotification(runtime, txId);

        {
            auto describe = DescribePath(runtime, "/MyRoot/Table");
            const auto* a = FindColumn(describe, "a");
            UNIT_ASSERT(a && !a->HasDefaultFromLiteral());
            CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
        }
    }

    Y_UNIT_TEST(RenameTableWithGeneratedColumnPreserved) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/TableRenamed");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), { NLs::PathNotExist });

        auto describe = DescribePath(runtime, "/MyRoot/TableRenamed");
        CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
    }

    Y_UNIT_TEST(TtlOnGeneratedColumnRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32"    }
              Columns { Name: "created" Type: "Timestamp" }
              Columns {
                  Name: "expires"
                  Type: "Timestamp"
                  DefaultFromExpression {
                      ExprText: "created"
                      Stored: true
                      DependencyColumnNames: ["created"]
                  }
              }
              KeyColumnNames: ["key"]
              TTLSettings {
                  Enabled { ColumnName: "expires" ExpireAfterSeconds: 3600 }
              }
        )",
            { { NKikimrScheme::StatusSchemeError, "Cannot enable TTL on generated column: 'expires'" } });
    }

    Y_UNIT_TEST(TtlOnDependencyColumnRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32"    }
              Columns { Name: "created" Type: "Timestamp" }
              Columns {
                  Name: "expires"
                  Type: "Timestamp"
                  DefaultFromExpression {
                      ExprText: "created"
                      Stored: true
                      DependencyColumnNames: ["created"]
                  }
              }
              KeyColumnNames: ["key"]
              TTLSettings {
                  Enabled { ColumnName: "created" ExpireAfterSeconds: 3600 }
              }
        )",
            { { NKikimrScheme::StatusSchemeError, "it is used by generated column 'expires'" } });
    }

    Y_UNIT_TEST(AlterFamilyOnGeneratedColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum_stored"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              Columns {
                  Name: "sum_virtual"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: false
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
              PartitionConfig {
                ColumnFamilies {
                  Id: 0
                  StorageConfig { SysLog {} Log {} }
                }
                ColumnFamilies {
                  Name: "alt"
                }
              }
        )");
        env.TestWaitNotification(runtime, txId);

        // STORED: family change to the existing "alt" family is accepted
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "sum_stored" FamilyName: "alt" }
        )");
        env.TestWaitNotification(runtime, txId);

        // VIRTUAL: family change is rejected
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "sum_virtual" FamilyName: "alt" }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "Cannot set column family for virtual generated column 'sum_virtual'" } });
    }

    Y_UNIT_TEST(CreateFamilyOnGeneratedColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        const char* familyConfig = R"(
              PartitionConfig {
                ColumnFamilies {
                  Id: 0
                  StorageConfig { SysLog {} Log {} }
                }
                ColumnFamilies {
                  Name: "alt"
                }
              }
        )";

        // STORED generated column in a non-default family: accepted
        TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
              Name: "StoredTable"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32"  }
              Columns { Name: "b"   Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  FamilyName: "alt"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )" << familyConfig);
        env.TestWaitNotification(runtime, txId);

        {
            auto describe = DescribePath(runtime, "/MyRoot/StoredTable");
            const auto* sum = FindColumn(describe, "sum");
            UNIT_ASSERT(sum && sum->HasDefaultFromExpression() && sum->GetDefaultFromExpression().GetStored());
            UNIT_ASSERT_VALUES_UNEQUAL(sum->GetFamily(), 0u);
        }

        // VIRTUAL generated column in a non-default family: rejected
        TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
              Name: "VirtualTable"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32"  }
              Columns { Name: "b"   Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  FamilyName: "alt"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: false
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )" << familyConfig,
            { { NKikimrScheme::StatusSchemeError, "Cannot set column family for virtual generated column 'sum'" } });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/VirtualTable"), { NLs::PathNotExist });
    }

    Y_UNIT_TEST(AlterGeneratedColumnNotNullRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32"  }
              Columns { Name: "b"   Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // SET NOT NULL: caught by the general "NotNull only via the dedicated flow" guard
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "sum" NotNull: true }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "Cannot set NotNull to true on column 'sum'" } });

        // DROP NOT NULL: caught by the generated-column guard
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "sum" NotNull: false }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "Can't change nullability of generated column 'sum'" } });

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
    }

    Y_UNIT_TEST(AlterDependencyNotNullAllowedAfterDropGenerated) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableNotNullDataColumns(true));
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32" NotNull: true }
              Columns { Name: "b"   Type: "Int32" }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // While the generated column exists, DROP NOT NULL on the dependency is rejected
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "a" NotNull: false }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "Can't change nullability of column 'a': it is used by generated column 'sum'" } });

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "sum" }
        )");
        env.TestWaitNotification(runtime, txId);

        // After the drop, DROP NOT NULL on the former dependency succeeds
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "a" NotNull: false }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            auto describe = DescribePath(runtime, "/MyRoot/Table");
            const auto* a = FindColumn(describe, "a");
            UNIT_ASSERT(a && !a->GetNotNull());
        }

        // SET NOT NULL (bypassing the general guard via an internal transaction) also succeeds now
        AsyncSend(runtime, TTestTxConfig::SchemeShard, InternalTransaction(AlterTableRequest(++txId, "/MyRoot", R"(
                  Name: "Table"
                  Columns { Name: "a" NotNull: true }
            )")));
        TestModificationResults(runtime, txId, { { NKikimrScheme::StatusAccepted } });
        env.TestWaitNotification(runtime, txId);
        {
            auto describe = DescribePath(runtime, "/MyRoot/Table");
            const auto* a = FindColumn(describe, "a");
            UNIT_ASSERT(a && a->GetNotNull());
        }
    }

    Y_UNIT_TEST(AddTtlOnDependencyAllowedAfterDropGenerated) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32"    }
              Columns { Name: "created" Type: "Timestamp" }
              Columns {
                  Name: "expires"
                  Type: "Timestamp"
                  DefaultFromExpression {
                      ExprText: "created"
                      Stored: true
                      DependencyColumnNames: ["created"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Rejected while the generated column depends on "created"
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              TTLSettings { Enabled { ColumnName: "created" ExpireAfterSeconds: 3600 } }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "it is used by generated column 'expires'" } });

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "expires" }
        )");
        env.TestWaitNotification(runtime, txId);

        // Allowed after the generated column is gone
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              TTLSettings { Enabled { ColumnName: "created" ExpireAfterSeconds: 3600 } }
        )");
        env.TestWaitNotification(runtime, txId);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(describe.GetPathDescription().GetTable().GetTTLSettings().GetEnabled().GetColumnName(), "created");
    }

    Y_UNIT_TEST(StoredGeneratedColumnFeatureFlagDisabled) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableGeneratedVirtual(true);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + 1"
                      Stored: true
                      DependencyColumnNames: ["a"]
                  }
              }
              KeyColumnNames: ["key"]
        )",
            { { NKikimrScheme::StatusSchemeError, "STORED GENERATED columns are disabled" } });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), { NLs::PathNotExist });
    }

    Y_UNIT_TEST_FLAGS_N(VirtualGeneratedColumnFeatureFlags, bool enableVirtual, bool enableAddVirtual, bool enableStored, bool enableAddStored) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableGeneratedVirtual(enableVirtual);
        flags.SetEnableAddColumnGeneratedVirtual(enableAddVirtual);
        flags.SetEnableGeneratedStored(enableStored);
        flags.SetEnableAddColumnGeneratedStored(enableAddStored);

        const TString schema = R"(
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )";
        const TString virtualColumn = R"(
            Columns {
                Name: "v"
                Type: "Uint32"
                DefaultFromExpression {
                    ExprText: "key + 1u"
                    Stored: false
                    DependencyColumnNames: ["key"]
                }
            }
        )";
        const TString create = R"(Name: "WithVirtual")" + schema + virtualColumn;
        const TString tableName = R"(Name: "Table")";
        const TString disabled = "VIRTUAL GENERATED columns are disabled";

        ui64 txId = 100;
        if (enableVirtual) {
            TestCreateTable(runtime, ++txId, "/MyRoot", create);
            env.TestWaitNotification(runtime, txId);
            CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/WithVirtual"), "v", "key + 1u", false, {"key"});
        } else {
            TestCreateTable(runtime, ++txId, "/MyRoot", create, {{NKikimrScheme::StatusSchemeError, disabled}});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/WithVirtual"), {NLs::PathNotExist});
        }

        TestCreateTable(runtime, ++txId, "/MyRoot", tableName + schema);
        env.TestWaitNotification(runtime, txId);
        const TString alter = tableName + virtualColumn;
        if (enableVirtual && enableAddVirtual) {
            TestAlterTable(runtime, ++txId, "/MyRoot", alter);
            env.TestWaitNotification(runtime, txId);
            CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "v", "key + 1u", false, {"key"});
        } else {
            const TString error = enableVirtual ? "EnableAddColumnGeneratedVirtual" : disabled;
            TestAlterTable(runtime, ++txId, "/MyRoot", alter, {{NKikimrScheme::StatusInvalidParameter, error}});
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "v"));
        }
    }

    Y_UNIT_TEST(AlterAddVirtualColumnRequiresExistingDependencies) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        const TString table = "Name: \"Table\"\n";
        TestCreateTable(runtime, ++txId, "/MyRoot", table + R"(
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const TString generated = R"(
            Columns {
                Name: "v"
                Type: "Int32"
                DefaultFromExpression {
                    ExprText: "d"
                    Stored: false
                    DependencyColumnNames: ["d"]
                }
            }
        )";
        const TString dependency = R"(Columns { Name: "d" Type: "Int32" })";

        for (const auto& columns : {generated + dependency, dependency + generated}) {
            TestAlterTable(runtime, ++txId, "/MyRoot", table + columns,
                {{NKikimrScheme::StatusInvalidParameter, "references an unknown column: d"}});

            const auto describe = DescribePath(runtime, "/MyRoot/Table");
            UNIT_ASSERT(!FindColumn(describe, "d"));
            UNIT_ASSERT(!FindColumn(describe, "v"));
        }

        TestAlterTable(runtime, ++txId, "/MyRoot", table + dependency);
        env.TestWaitNotification(runtime, txId);
        TestAlterTable(runtime, ++txId, "/MyRoot", table + generated);
        env.TestWaitNotification(runtime, txId);
        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "v", "d", false, {"d"});
    }

    Y_UNIT_TEST(AlterAddVirtualColumnWithDependencyNullabilityChangeRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableNotNullDataColumns(true));
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        const TString table = "Name: \"Table\"\n";
        TestCreateTable(runtime, ++txId, "/MyRoot", table + R"(
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" NotNull: true }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const TString generated = R"(
            Columns {
                Name: "v"
                Type: "Int32"
                DefaultFromExpression {
                    ExprText: "a"
                    Stored: false
                    DependencyColumnNames: ["a"]
                }
            }
        )";
        const TString dependency = R"(Columns { Name: "a" NotNull: false })";

        for (const auto& columns : {generated + dependency, dependency + generated}) {
            TestAlterTable(runtime, ++txId, "/MyRoot", table + columns,
                {{NKikimrScheme::StatusInvalidParameter, "dependency 'a' has a pending change"}});

            const auto describe = DescribePath(runtime, "/MyRoot/Table");
            const auto* a = FindColumn(describe, "a");
            UNIT_ASSERT(a && a->GetNotNull());
            UNIT_ASSERT(!FindColumn(describe, "v"));
        }

        TestAlterTable(runtime, ++txId, "/MyRoot", table + dependency);
        env.TestWaitNotification(runtime, txId);
        TestAlterTable(runtime, ++txId, "/MyRoot", table + generated);
        env.TestWaitNotification(runtime, txId);
        const auto describe = DescribePath(runtime, "/MyRoot/Table");
        const auto* a = FindColumn(describe, "a");
        UNIT_ASSERT(a && !a->GetNotNull());
        CheckGeneratedColumn(describe, "v", "a", false, {"a"});
    }

    Y_UNIT_TEST(AlterAddVirtualColumnValidatesDependencies) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              Columns { Name: "b" Type: "Int32" }
              Columns { Name: "building" Type: "Int32" IsBuildInProgress: true }
              Columns { Name: "setting_not_null" Type: "Int32" SetNotNullInProgress: true }
              Columns {
                  Name: "existing"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const TVector<std::pair<TString, TString>> cases = {
            {"v", "can not reference itself"},
            {"missing", "references an unknown column"},
            {"existing", "references another generated column"},
            {"building", "dependency 'building' has a pending change"},
            {"setting_not_null", "dependency 'setting_not_null' has a pending change"},
        };

        for (const auto& [dependency, error] : cases) {
            TestAlterTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
                  Name: "Table"
                  Columns {
                      Name: "v"
                      Type: "Int32"
                      DefaultFromExpression {
                          ExprText: "a + 2"
                          Stored: false
                          DependencyColumnNames: [")" << dependency << R"("]
                      }
                  }
            )", {{NKikimrScheme::StatusInvalidParameter, error}});

            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "v"));
        }

        const TString addVirtualColumn = R"(
              Name: "Table"
              Columns {
                  Name: "v"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "b + 1"
                      Stored: false
                      DependencyColumnNames: ["b"]
                  }
              }
        )";
        for (const auto* change : {R"(DropColumns { Name: "b" })", R"(Columns { Name: "b" EmptyDefault: NULL_VALUE })"}) {
            TestAlterTable(runtime, ++txId, "/MyRoot", addVirtualColumn + change,
                {{NKikimrScheme::StatusInvalidParameter, "dependency 'b' has a pending change"}});
        }

        const auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(describe, "b"));
        UNIT_ASSERT(!FindColumn(describe, "v"));
    }

    Y_UNIT_TEST_FLAG(GeneratedColumnTrustsSuppliedDependencies, AlterAddColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        CreateTableWithVirtualColumn(runtime, env, txId, "Table", R"(
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              Columns { Name: "b" Type: "Int32" }
              KeyColumnNames: ["key"]
        )", R"(
              Columns {
                  Name: "v"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + 1"
                      Stored: false
                      DependencyColumnNames: ["b"]
                  }
              }
        )", AlterAddColumn);

        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "v", "a + 1", false, {"b"});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "b" }
        )", {{NKikimrScheme::StatusInvalidParameter, "used by generated column"}});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "a" }
        )");
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "a"));
    }

    Y_UNIT_TEST(AlterAddVirtualGeneratedColumnFeatureFlags) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);
        runtime.GetAppData().FeatureFlags.ClearEnableAddColumnGeneratedVirtual();
        UNIT_ASSERT(!runtime.GetAppData().FeatureFlags.GetEnableAddColumnGeneratedVirtual());

        ui64 txId = 100;
        const TString virtualColumn = R"(
              Columns {
                  Name: "v"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
        )";
        TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              KeyColumnNames: ["key"]
        )" << virtualColumn);
        env.TestWaitNotification(runtime, txId);
        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "v", "a + 1", false, {"a"});

        const TString addition = R"(
              Name: "Table"
              Columns {
                  Name: "added"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a - 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
        )";
        TestAlterTable(runtime, ++txId, "/MyRoot", addition,
            {{NKikimrScheme::StatusInvalidParameter, "EnableAddColumnGeneratedVirtual"}});
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "added"));

        runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedVirtual(true);
        runtime.GetAppData().FeatureFlags.SetEnableGeneratedVirtual(false);
        TestAlterTable(runtime, ++txId, "/MyRoot", addition,
            {{NKikimrScheme::StatusInvalidParameter, "VIRTUAL GENERATED columns are disabled"}});

        runtime.GetAppData().FeatureFlags.SetEnableGeneratedVirtual(true);
        TestAlterTable(runtime, ++txId, "/MyRoot", addition);
        env.TestWaitNotification(runtime, txId);
        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "added", "a - 1", false, {"a"});

        runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedVirtual(false);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "b" Type: "Int32" }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "added" }
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "added"));
    }

    Y_UNIT_TEST_FLAG(AlterAddVirtualColumnOnTtlDependency, DisableTtl) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "ts" Type: "Timestamp" }
              KeyColumnNames: ["key"]
              TTLSettings { Enabled { ColumnName: "ts" ExpireAfterSeconds: 3600 } }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
              Name: "Table"
              Columns {
                  Name: "v"
                  Type: "Timestamp"
                  DefaultFromExpression {
                      ExprText: "ts"
                      Stored: false
                      DependencyColumnNames: ["ts"]
                  }
              }
        )" << (DisableTtl ? "TTLSettings { Disabled {} }" : ""));
        env.TestWaitNotification(runtime, txId);

        const auto describe = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(describe, "v", "ts", false, {"ts"});
        const auto& ttl = describe.GetPathDescription().GetTable().GetTTLSettings();
        if (DisableTtl) {
            UNIT_ASSERT(ttl.HasDisabled());
        } else {
            UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetColumnName(), "ts");
            UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetExpireAfterSeconds(), 3600u);
        }
    }

    Y_UNIT_TEST(AlterAddVirtualColumnChecksMigratedTableVersion) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(Name: "Tenant")");
        TestAlterSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot/Tenant", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestUpgradeSubDomain(runtime, ++txId, "/MyRoot", "Tenant");
        env.TestWaitNotification(runtime, txId);

        TestUpgradeSubDomainDecision(runtime, ++txId, "/MyRoot", "Tenant", NKikimrSchemeOp::TUpgradeSubDomain::Commit);
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Tenant"), {
            NLs::IsExternalSubDomain("Tenant"),
            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
        });
        const auto describe = DescribePath(runtime, tenantSchemeShard, "/MyRoot/Tenant/Table");
        const auto& table = describe.GetPathDescription().GetTable();
        const auto& self = describe.GetPathDescription().GetSelf();
        const TPathId pathId(self.GetSchemeshardId(), self.GetPathId());
        UNIT_ASSERT_VALUES_EQUAL(pathId.OwnerId, TTestTxConfig::SchemeShard);
        UNIT_ASSERT_VALUES_UNEQUAL(pathId.OwnerId, tenantSchemeShard);

        const auto sendAlter = [&](ui64 expectedVersion, bool explicitOwner) {
            auto* request = AlterTableRequest(tenantSchemeShard, ++txId, "/MyRoot/Tenant", R"(
                Name: "Table"
                Columns {
                    Name: "v"
                    Type: "Uint64"
                    DefaultFromExpression {
                        ExprText: "key"
                        DependencyColumnNames: ["key"]
                    }
                }
            )");
            auto& tx = *request->Record.MutableTransaction(0);
            pathId.ToProto(tx.MutableAlterTable()->MutablePathId());
            auto& applyIf = *tx.AddApplyIf();
            applyIf.SetPathId(pathId.LocalPathId);
            if (explicitOwner) {
                applyIf.SetPathOwnerId(pathId.OwnerId);
            }
            applyIf.SetPathVersion(expectedVersion);
            applyIf.SetCheckEntityVersion(true);
            AsyncSend(runtime, tenantSchemeShard, request);
        };

        const auto version = table.GetTableSchemaVersion();
        sendAlter(version, false);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusPreconditionFailed, "no path with id"}});

        sendAlter(version + 1, true);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusPreconditionFailed, "path version mistmach"}});

        sendAlter(version, true);
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);
        CheckGeneratedColumn(DescribePath(runtime, tenantSchemeShard, "/MyRoot/Tenant/Table"), "v", "key", false, {"key"});
    }

    Y_UNIT_TEST(AlterAddVirtualColumnKeepsExistingTtlAfterQuotaChange) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
        )");
        env.TestWaitNotification(runtime, txId);

        const auto ttlRunInterval = TDuration::Minutes(15);
        const TString ttlSettings = Sprintf(R"(
            TTLSettings {
                Enabled {
                    ColumnName: "ts"
                    ExpireAfterSeconds: 3600
                    SysSettings { RunInterval: %)" PRIu64 R"( }
                }
            }
        )", ttlRunInterval.GetValue());

        TestCreateTable(runtime, ++txId, "/MyRoot/Tenant", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
        )" + ttlSettings);
        env.TestWaitNotification(runtime, txId);

        TestAlterSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
            DatabaseQuotas { ttl_min_run_internal_seconds: 1800 }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot/Tenant", R"(
            Name: "Table"
        )" + ttlSettings, {{NKikimrScheme::StatusInvalidParameter, "TTL run interval cannot be less than limit: 1800"}});

        TestAlterTable(runtime, ++txId, "/MyRoot/Tenant", R"(
            Name: "Table"
            Columns {
                Name: "v"
                Type: "Uint64"
                DefaultFromExpression {
                    ExprText: "key"
                    DependencyColumnNames: ["key"]
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto describe = DescribePath(runtime, "/MyRoot/Tenant/Table");
        CheckGeneratedColumn(describe, "v", "key", false, {"key"});
        const auto& ttl = describe.GetPathDescription().GetTable().GetTTLSettings().GetEnabled();
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetColumnName(), "ts");
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetSysSettings().GetRunInterval(), ttlRunInterval.GetValue());
    }

    Y_UNIT_TEST(AlterAddNotNullVirtualColumnSurvivesRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        CreateTableWithVirtualColumn(runtime, env, txId, "Table", R"(
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              KeyColumnNames: ["key"]
        )", R"(
              Columns {
                  Name: "v"
                  Type: "Int32"
                  NotNull: true
                  DefaultFromExpression {
                      ExprText: "COALESCE(a, 0) + 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
        )", /* alterAddColumn */ true);

        const auto checkSchema = [&]() {
            const auto describe = DescribePath(runtime, "/MyRoot/Table");
            CheckGeneratedColumn(describe, "v", "COALESCE(a, 0) + 1", false, {"a"});
            UNIT_ASSERT(FindColumn(describe, "v")->GetNotNull());
            const auto datashard = GetDataShardTableDescription(runtime, "/MyRoot/Table");
            UNIT_ASSERT(!FindDataShardColumn(datashard, "v"));
        };
        checkSchema();

        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        checkSchema();

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "a" }
        )", {{NKikimrScheme::StatusInvalidParameter, "used by generated column 'v'"}});
    }

    Y_UNIT_TEST(VirtualColumnRejectsPgResultTypes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableTablePgTypes(true).DisablePgCompatibility(false));
        EnableGeneratedColumns(runtime);

        const TString table = R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "payload" Type: "pgint4" }
            KeyColumnNames: ["key"]
        )";
        const auto virtualColumn = [](bool notNull) -> TString {
            return TStringBuilder() << R"(
                Columns {
                    Name: "v"
                    Type: "pgint4"
                    NotNull: )" << (notNull ? "true" : "false") << R"(
                    DefaultFromExpression {
                        ExprText: "payload"
                        Stored: false
                        DependencyColumnNames: ["payload"]
                    }
                }
            )";
        };
        const TString error = "VIRTUAL GENERATED columns with PostgreSQL result types are not supported";

        ui64 txId = 100;
        for (const bool notNull : {false, true}) {
            TestCreateTable(runtime, ++txId, "/MyRoot", table + virtualColumn(notNull), {{NKikimrScheme::StatusSchemeError, error}});
        }

        TestCreateTable(runtime, ++txId, "/MyRoot", table);
        env.TestWaitNotification(runtime, txId);

        for (const bool notNull : {false, true}) {
            TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table")" + virtualColumn(notNull), {{NKikimrScheme::StatusInvalidParameter, error}});
        }

        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "v"));
    }

    Y_UNIT_TEST(VirtualColumnRejectsFulltextRowId) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableNotNullDataColumns(true));
        EnableGeneratedColumns(runtime);

        const TString table = R"(
            Name: "Table"
            SystemColumnNamesAllowed: true
        )";
        const TString key = R"(
            Columns { Name: "key" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )";
        const TString virtualRowId = R"(
            Columns {
                Name: "__ydb_row_id"
                Type: "Uint64"
                NotNull: true
                DefaultFromExpression { ExprText: "1ul" Stored: false }
            }
        )";
        const TString error = "Column '__ydb_row_id' cannot be VIRTUAL GENERATED";

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", table + key + virtualRowId, {{NKikimrScheme::StatusSchemeError, error}});
        TestCreateTable(runtime, ++txId, "/MyRoot", table + key);
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", table + virtualRowId, {{NKikimrScheme::StatusInvalidParameter, error}});
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "__ydb_row_id"));
    }

    Y_UNIT_TEST(AlterCannotAddStoredGeneratedColumnWithoutBackfill) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns {
                Name: "sum"
                Type: "Int32"
                DefaultFromExpression {
                    ExprText: "a + 1"
                    Stored: true
                    DependencyColumnNames: ["a"]
                }
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "Adding STORED GENERATED columns is not supported"}});

        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "sum"));
    }

    Y_UNIT_TEST(AlterAddStoredGeneratedColumnFeatureFlagDisabled) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32"  }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(false);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + 1"
                      Stored: true
                      DependencyColumnNames: ["a"]
                  }
              }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "STORED GENERATED columns are disabled" } });

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(describe, "sum"));
    }

    Y_UNIT_TEST_FLAG(AlterSetSequenceDefaultOnGeneratedDependencyRejected, Stored) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateSequence(runtime, ++txId, "/MyRoot", R"pb(Name: "seq")pb");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"pb(
            Name: "Table"
            Columns { Name: "k" Type: "Int64" }
            Columns { Name: "d" Type: "Int64" }
            Columns {
                Name: "g"
                Type: "Int64"
                DefaultFromExpression {
                    ExprText: "d * 10"
                    Stored: )pb" << (Stored ? "true" : "false") << R"pb(
                    DependencyColumnNames: ["d"]
                }
            }
            KeyColumnNames: ["k"]
        )pb");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"pb(
            Name: "Table"
            Columns { Name: "d" DefaultFromSequence: "/MyRoot/seq" }
        )pb", {{NKikimrScheme::StatusInvalidParameter, "Cannot set sequence default for column 'd': it is used by generated column 'g'"}});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"pb(
            Name: "Table"
            Columns { Name: "d" DefaultFromSequence: "/MyRoot/seq" }
            DropColumns { Name: "g" }
        )pb");
        env.TestWaitNotification(runtime, txId);

        const auto describe = DescribePath(runtime, "/MyRoot/Table");
        const auto* column = FindColumn(describe, "d");
        UNIT_ASSERT(column && column->HasDefaultFromSequence());
        UNIT_ASSERT_VALUES_EQUAL(column->GetDefaultFromSequence(), "/MyRoot/seq");
        UNIT_ASSERT(!FindColumn(describe, "g"));
    }

    Y_UNIT_TEST(AlterAddVirtualColumnWithSerialDependency) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"pb(
            TableDescription {
                Name: "Table"
                Columns { Name: "k" Type: "Int64" }
                Columns { Name: "d" Type: "Int64" DefaultFromSequence: "_serial_column_d" }
                KeyColumnNames: ["k"]
            }
            SequenceDescription { Name: "_serial_column_d" MinValue: 1 }
        )pb");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"pb(
            Name: "Table"
            Columns {
                Name: "g"
                Type: "Int64"
                DefaultFromExpression {
                    ExprText: "d * 10"
                    DependencyColumnNames: ["d"]
                }
            }
        )pb");
        env.TestWaitNotification(runtime, txId);

        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "g", "d * 10", false, {"d"});
    }
}
