#include "move_replace_path_types.h"
#include <ydb/core/base/table_index.h>
#include <ydb/core/tx/schemeshard/ut_move/move_replace_path_types.h_serialized.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/change_exchange.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/local_indexes.h>

#include <util/generic/size_literals.h>
#include <util/string/cast.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;
using namespace NKikimr::NTableIndex::NKMeans;

void SetEnableMoveIndex(TTestActorRuntime &runtime, TTestEnv&, ui64 schemeShard, bool value) {
    auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();

    NKikimrConfig::TFeatureFlags features;
    features.SetEnableMoveIndex(value);
    features.SetEnableAddUniqueIndex(true);
    features.SetEnableOnlineAddUniqueIndex(true);
    *request->Record.MutableConfig()->MutableFeatureFlags() = features;
    SetConfig(runtime, schemeShard, std::move(request));
}

Y_UNIT_TEST_SUITE(TSchemeShardMoveTest) {
    Y_UNIT_TEST(Boot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
    }

    Y_UNIT_TEST(RejectsAndBasic) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              Columns { Name: "value2" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Sync"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "Async"
              KeyColumnNames: ["value1"]
              Type: EIndexTypeGlobalAsync
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestBuildUniqIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table1", "Uniq", {"value2"});
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 7;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              Columns { Name: "value2" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Sync"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "Async"
              KeyColumnNames: ["value1"]
              Type: EIndexTypeGlobalAsync
            }
            IndexDescription {
              Name: "Uniq"
              KeyColumnNames: ["value2"]
              Type: EIndexTypeGlobalUnique
            }
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 7;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(3),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(8)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(6),
                            NLs::CheckColumns("Table1", {"key", "value0", "value1", "value2"}, {}, {"key"}),
                            NLs::IndexesCount(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table2"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table2", {"key", "value0", "value1", "value2"}, {}, {"key"}),
                            NLs::IndexesCount(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Moved1"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Moved2"),
                           {NLs::PathNotExist});

        {
            ++txId;
            auto op = MoveTableRequest(txId,  "/MyRoot/Table1", "/MyRoot/Table2");
            AsyncSend(runtime, TTestTxConfig::SchemeShard, op);
            TestModificationResult(runtime, txId, NKikimrScheme::StatusSchemeError);
        }

        {
            ++txId;
            auto op = MoveTableRequest(txId,  "/MyRoot/Table1", "/MyRoot/Table1");
            AsyncSend(runtime, TTestTxConfig::SchemeShard, op);
            TestModificationResult(runtime, txId, NKikimrScheme::StatusSchemeError);
        }

        {
            ++txId;
            auto op = MoveTableRequest(txId,  "/MyRoot/Table1", "/MyRoot/NoSuchDir/Moved1");
            AsyncSend(runtime, TTestTxConfig::SchemeShard, op);
            TestModificationResult(runtime, txId, NKikimrScheme::StatusPathDoesNotExist);
        }

        {
            ++txId;
            auto first = MoveTableRequest(txId,  "/MyRoot/Table1", "/MyRoot/Moved1");
            auto second = MoveTableRequest(txId,  "/MyRoot/Table1", "/MyRoot/Moved2");
            auto combination = CombineSchemeTransactions({first, second});

            AsyncSend(runtime, TTestTxConfig::SchemeShard, combination);
            TestModificationResult(runtime, txId, NKikimrScheme::StatusInvalidParameter);
        }

        {
            ++txId;
            auto first = MoveTableRequest(txId,  "/MyRoot/Table1", "/MyRoot/Moved1");
            auto second = MoveTableRequest(txId,  "/MyRoot/Table2", "/MyRoot/Moved1");
            auto combination = CombineSchemeTransactions({first, second});

            AsyncSend(runtime, TTestTxConfig::SchemeShard, combination);
            TestModificationResult(runtime, txId, NKikimrScheme::StatusInvalidParameter);
        }

        {
            ++txId;
            auto first = DropTableRequest(txId,  "/MyRoot", "Table1");
            auto second = MoveTableRequest(txId,  "/MyRoot/Table1", "/MyRoot/Table1");
            auto combination = CombineSchemeTransactions({first, second});
            AsyncSend(runtime, TTestTxConfig::SchemeShard, combination);
            TestModificationResult(runtime, txId, NKikimrScheme::StatusInvalidParameter);
        }

        {
            ++txId;
            auto first = DropTableRequest(txId,  "/MyRoot", "Table2");
            auto second = MoveTableRequest(txId,  "/MyRoot/Table1", "/MyRoot/Moved1");
            auto third = MoveTableRequest(txId,  "/MyRoot/Table2", "/MyRoot/Moved1");
            auto combination = CombineSchemeTransactions({first, second, third});
            AsyncSend(runtime, TTestTxConfig::SchemeShard, combination);
            TestModificationResult(runtime, txId, NKikimrScheme::StatusInvalidParameter);
        }

        {
            ++txId;
            auto first = MoveTableRequest(txId,  "/MyRoot/Table1", "/MyRoot/Table2");
            auto second = MoveTableRequest(txId,  "/MyRoot/Table2", "/MyRoot/Table1");
            auto combination = CombineSchemeTransactions({first, second});
            AsyncSend(runtime, TTestTxConfig::SchemeShard, combination);
            TestModificationResult(runtime, txId, NKikimrScheme::StatusSchemeError);
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(3),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(8)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(6),
                            NLs::CheckColumns("Table1", {"key", "value0", "value1", "value2"}, {}, {"key"}),
                            NLs::IndexesCount(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table2"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table2", {"key", "value0", "value1", "value2"}, {}, {"key"}),
                            NLs::IndexesCount(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Moved1"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Moved2"),
                           {NLs::PathNotExist});

        {
            //success op
            ++txId;
            auto first = MoveTableRequest(txId,  "/MyRoot/Table2", "/MyRoot/Moved2");
            auto second = MoveTableRequest(txId,  "/MyRoot/Table1", "/MyRoot/Table2");
            auto combination = CombineSchemeTransactions({first, second});
            AsyncSend(runtime, TTestTxConfig::SchemeShard, combination);
            TestModificationResult(runtime, txId);
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"),
                               {NLs::PathNotExist});

            TestDescribeResult(DescribePath(runtime, "/MyRoot/Table2"),
                               {NLs::IsTable,
                                NLs::PathVersionEqual(7),
                                NLs::CheckColumns("Table2", {"key", "value0", "value1", "value2"}, {}, {"key"})});

            TestDescribeResult(DescribePath(runtime, "/MyRoot/Moved2"),
                               {NLs::IsTable,
                                NLs::PathVersionEqual(5),
                                NLs::CheckColumns("Moved2", {"key", "value0", "value1", "value2"}, {}, {"key"})});

            TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                               {NLs::ChildrenCount(3),
                                NLs::PathsInsideDomain(expectedDomainPaths),
                                NLs::ShardsInsideDomain(8)});
        }
    }

    Y_UNIT_TEST(MoveTableForBackup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime,
                     TTestEnvOptions());

        ui64 txId = 100;

        // create src table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "value" Type: "Utf8"}
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true), {
            NLs::IsBackupTable(false),
        });

        // simple copy table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "IsBackupTable"
            CopyFromTable: "/MyRoot/Table"
            IsBackup: true
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/IsBackupTable", true), {
            NLs::IsBackupTable(true),
        });

        {
            ++txId;
            auto op = MoveTableRequest(txId, "/MyRoot/IsBackupTable","/MyRoot/IsBackupTableMoved");
            AsyncSend(runtime, TTestTxConfig::SchemeShard, op);
            TestModificationResult(runtime, txId, NKikimrScheme::StatusSchemeError);
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/IsBackupTableMoved", true), {
             NLs::PathNotExist
        });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/IsBackupTable", true), {
            NLs::IsBackupTable(true),
        });

        TestDropTable(runtime, ++txId, "/MyRoot", "IsBackupTable");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/IsBackupTable", true), {
             NLs::PathNotExist
        });
    }


    Y_UNIT_TEST(TwoTables) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 1;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(3),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(2)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table1", {"key", "value"}, {}, {"key"})});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table2"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table2", {"key", "value"}, {}, {"key"})});

        ++txId;
        auto first = MoveTableRequest(txId,  "/MyRoot/Table1", "/MyRoot/TableMove1");
        auto second = MoveTableRequest(txId,  "/MyRoot/Table2", "/MyRoot/TableMove2");
        auto combination = CombineSchemeTransactions({first, second});
        AsyncSend(runtime, TTestTxConfig::SchemeShard, combination);
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableMove1"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("TableMove1", {"key", "value"}, {}, {"key"})});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table2"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableMove2"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("TableMove2", {"key", "value"}, {}, {"key"})});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(3),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(2)});
    }

    // Move-with-replace test. Machinery for parametrized test.

    // Objects creation and verification

    using CreateRequestMethod = TEvSchemeShard::TEvModifySchemeTransaction* (*)(const TString& workingDir, const TString& name);
    using IdentityChecksMethod = TVector<NLs::TCheckFunc> (*)(const TString& name);

    struct TCreatePathOp {
        // Scheme object create request generator
        CreateRequestMethod CreateRequest;
        // Path and shard count that will be created by creating the object
        ui32 PathCount = 1;
        ui32 ShardCount = 1;
        // Some identity check for the created object (to verify result path after replacement)
        IdentityChecksMethod CreateIdentityChecks;
        // Suffix appended to the created object path to get the actual path subject to move.
        // Used for objects nested inside the created one (e.g. an index impl table).
        TString PathSuffix;
    };

    TCreatePathOp CreateOpRowTable() {
        return {
            .CreateRequest = [](const TString& workingDir, const TString& name) {
                const TString modifyScheme = Sprintf(
                    R"(
                        Name: "%s"
                        Columns { Name: "key"   Type: "Uint64" }
                        Columns { Name: "value0" Type: "Utf8" }
                        Columns { Name: "value1" Type: "Utf8" }
                        KeyColumnNames: ["key"]
                    )",
                    name.c_str()
                );
                return CreateTableRequest(0 /* txId */, workingDir, modifyScheme);
            },
            .PathCount = 1,
            .ShardCount = 1,
            .CreateIdentityChecks = [](const TString& name) -> TVector<NLs::TCheckFunc> {
                return {
                    NLs::IsTable,
                    NLs::CheckColumns(name, {"key", "value0", "value1"}, {}, {"key"}, /*strictCount*/ true),
                    NLs::IndexesCount(0),
                };
            }
        };
    }

    TCreatePathOp CreateOpRowTableWithLocalIndex() {
        return {
            .CreateRequest = [](const TString& workingDir, const TString& name) {
                const TString modifyScheme = Sprintf(
                    R"(
                        TableDescription {
                            Name: "%s"
                            Columns { Name: "key"   Type: "Uint64" }
                            Columns { Name: "value0" Type: "Utf8" }
                            Columns { Name: "value1" Type: "Utf8" }
                            KeyColumnNames: ["key"]
                            PartitionConfig {
                                ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.01 }
                            }
                        }
                        IndexDescription {
                            Name: "LocalBloom"
                            Type: EIndexTypeLocalBloomFilter
                            State: EIndexStateReady
                            KeyColumnNames: ["key"]
                            BloomFilterDescription { FalsePositiveProbability: 0.01 }
                        }
                    )",
                    name.c_str()
                );
                return CreateIndexedTableRequest(0 /* txId */, workingDir, modifyScheme);
            },
            .PathCount = 2,
            .ShardCount = 1,
            .CreateIdentityChecks = [](const TString& name) -> TVector<NLs::TCheckFunc> {
                return {
                    NLs::IsTable,
                    NLs::CheckColumns(name, {"key", "value0", "value1"}, {}, {"key"}, /*strictCount*/ true),
                    NLs::IndexesCount(1),
                };
            }
        };
    }

    TCreatePathOp CreateOpRowTableWithGlobalIndexes() {
        return {
            .CreateRequest = [](const TString& workingDir, const TString& name) {
                const TString modifyScheme = Sprintf(
                    R"(
                        TableDescription {
                            Name: "%s"
                            Columns { Name: "key"   Type: "Uint64" }
                            Columns { Name: "value0" Type: "Utf8" }
                            Columns { Name: "value1" Type: "Utf8" }
                            KeyColumnNames: ["key"]
                        }
                        IndexDescription {
                            Name: "Sync"
                            KeyColumnNames: ["value0"]
                        }
                        IndexDescription {
                            Name: "Async"
                            KeyColumnNames: ["value1"]
                            Type: EIndexTypeGlobalAsync
                        }
                    )",
                    name.c_str()
                );
                return CreateIndexedTableRequest(0 /* txId */, workingDir, modifyScheme);
            },
            .PathCount = 5,
            .ShardCount = 3,
            .CreateIdentityChecks = [](const TString& name) -> TVector<NLs::TCheckFunc> {
                return {
                    NLs::IsTable,
                    NLs::CheckColumns(name, {"key", "value0", "value1"}, {}, {"key"}, /*strictCount*/ true),
                    NLs::IndexesCount(2),
                    // NLs::ChildrenCount(2),
                };
            }
        };
    }

    TCreatePathOp CreateOpRowTableWithLocalAndGlobalIndexes() {
        return {
            .CreateRequest = [](const TString& workingDir, const TString& name) {
                const TString modifyScheme = Sprintf(
                    R"(
                        TableDescription {
                            Name: "%s"
                            Columns { Name: "key"   Type: "Uint64" }
                            Columns { Name: "value0" Type: "Utf8" }
                            Columns { Name: "value1" Type: "Utf8" }
                            KeyColumnNames: ["key"]
                            PartitionConfig {
                                ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.01 }
                            }
                        }
                        IndexDescription {
                            Name: "LocalBloom"
                            Type: EIndexTypeLocalBloomFilter
                            State: EIndexStateReady
                            KeyColumnNames: ["key"]
                            BloomFilterDescription { FalsePositiveProbability: 0.01 }
                        }
                        IndexDescription {
                            Name: "Sync"
                            KeyColumnNames: ["value0"]
                        }
                        IndexDescription {
                            Name: "Async"
                            KeyColumnNames: ["value1"]
                            Type: EIndexTypeGlobalAsync
                        }
                    )",
                    name.c_str()
                );
                return CreateIndexedTableRequest(0 /* txId */, workingDir, modifyScheme);
            },
            .PathCount = 6,
            .ShardCount = 3,
            .CreateIdentityChecks = [](const TString& name) -> TVector<NLs::TCheckFunc> {
                return {
                    NLs::IsTable,
                    NLs::CheckColumns(name, {"key", "value0", "value1"}, {}, {"key"}, /*strictCount*/ true),
                    NLs::IndexesCount(3),
                };
            }
        };
    }

    TCreatePathOp CreateOpDirectory() {
        return {
            .CreateRequest = [](const TString& workingDir, const TString& name) {
                return MkDirRequest(0 /* txId */, workingDir, name);
            },
            .PathCount = 1,
            .ShardCount = 0,
            .CreateIdentityChecks = [](const TString& /*name*/) -> TVector<NLs::TCheckFunc> {
                return {
                    NLs::IsDirectory,
                    NLs::ChildrenCount(0),
                };
            }
        };
    }

    TCreatePathOp CreateOpColumnTable() {
        return {
            .CreateRequest = [](const TString& workingDir, const TString& name) {
                const TString modifyScheme = Sprintf(
                    R"(
                        Name: "%s"
                        ColumnShardCount: 1
                        Schema {
                            Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                            Columns { Name: "resource_id" Type: "Utf8" }
                            Columns { Name: "uid" Type: "Utf8" NotNull: true }
                            KeyColumnNames: "timestamp"
                            KeyColumnNames: "uid"
                        }
                    )",
                    name.c_str()
                );
                return CreateColumnTableRequest(0 /* txId */, workingDir, modifyScheme);
            },
            .PathCount = 1,
            .ShardCount = 1,
            .CreateIdentityChecks = [](const TString& /*name*/) -> TVector<NLs::TCheckFunc> {
                return {
                    NLs::IsColumnTable,
                    NLs::ColumnTableIndexesCount(0),
                    NLs::ChildrenCount(0),
                };
            }
        };
    }

    TCreatePathOp CreateOpColumnTableWithIndexes() {
        // Advanced case from the start: table with (local) indexes
        return {
            .CreateRequest = [](const TString& workingDir, const TString& name) {
                const TString modifyScheme = NLocalIndexes::OlapTableWithBloomAndNgramIndexes(name);
                return CreateColumnTableRequest(0 /* txId */, workingDir, modifyScheme);
            },
            .PathCount = 3,
            .ShardCount = 1,
            .CreateIdentityChecks = [](const TString& /*name*/) -> TVector<NLs::TCheckFunc> {
                return {
                    NLs::IsColumnTable,
                    NLs::ColumnTableIndexesCount(2),
                    NLs::ChildrenCount(2),
                };
            }
        };
    }

    TCreatePathOp CreateOpRowTableIndexImplTable() {
        // A row table with a global async index; the actual path subject
        // to move is the hidden index impl table of the async index.
        return {
            .CreateRequest = [](const TString& workingDir, const TString& name) {
                const TString modifyScheme = Sprintf(
                    R"(
                        TableDescription {
                            Name: "%s"
                            Columns { Name: "key"   Type: "Uint64" }
                            Columns { Name: "value0" Type: "Utf8" }
                            Columns { Name: "value1" Type: "Utf8" }
                            KeyColumnNames: ["key"]
                        }
                        IndexDescription {
                            Name: "Async"
                            KeyColumnNames: ["value1"]
                            Type: EIndexTypeGlobalAsync
                        }
                    )",
                    name.c_str()
                );
                return CreateIndexedTableRequest(0 /* txId */, workingDir, modifyScheme);
            },
            .PathCount = 3, // table + index dir + index impl table
            .ShardCount = 2, // main table shard + index impl table shard
            .CreateIdentityChecks = [](const TString& name) -> TVector<NLs::TCheckFunc> {
                return {
                    NLs::IsTable,
                    NLs::CheckColumns(name, {"key", "value0", "value1"}, {}, {"key"}, /*strictCount*/ true),
                    NLs::IndexesCount(1),
                };
            },
            .PathSuffix = "/Async/indexImplTable",
        };
    }

    TCreatePathOp PathCreateOp(EMoveReplaceTestPathType pathType) {
        switch (pathType) {
            case EMoveReplaceTestPathType::RowTable: return CreateOpRowTable();
            case EMoveReplaceTestPathType::RowTableWithLocalIndex: return CreateOpRowTableWithLocalIndex();
            case EMoveReplaceTestPathType::RowTableWithGlobalIndexes: return CreateOpRowTableWithGlobalIndexes();
            case EMoveReplaceTestPathType::RowTableWithLocalAndGlobalIndexes: return CreateOpRowTableWithLocalAndGlobalIndexes();
            case EMoveReplaceTestPathType::ColumnTable: return CreateOpColumnTable();
            case EMoveReplaceTestPathType::ColumnTableWithIndexes: return CreateOpColumnTableWithIndexes();
            case EMoveReplaceTestPathType::Directory: return CreateOpDirectory();
            case EMoveReplaceTestPathType::RowTableIndexImplTable: return CreateOpRowTableIndexImplTable();
        }
    }

    void TestCreateObject(const TCreatePathOp& op, TTestActorRuntime& runtime, ui64 txId, const TString& workingDir, const TString& name) {
        auto* ev = op.CreateRequest(workingDir, name);

        NKikimrScheme::TEvModifySchemeTransaction& t = ev->Record;
        t.SetTxId(txId);
        t.SetTabletId(TTestTxConfig::SchemeShard);

        AsyncSend(runtime, TTestTxConfig::SchemeShard, ev);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusAccepted}});
    }

    void TestMoveReplace(TTestActorRuntime& runtime, ui64 txId, const TString& srcPath, const TString& dstPath,
            const TVector<TExpectedResult>& expectedResults = {{NKikimrScheme::StatusAccepted}}) {
        //NOTE: DropTableRequest generates ESchemeOpDropTable operation, which is row table specific
        // but will work here in general way for any table type due to hackish/magical way
        // drop-table is implemented (see CreateDropIndexedTable for details)
        auto* dstDrop = DropTableRequest(txId, TString(ExtractParent(dstPath)), TString(ExtractBase(dstPath)));
        auto* srcMove = MoveTableRequest(txId, srcPath, dstPath);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, CombineSchemeTransactions({dstDrop, srcMove}));
        TestModificationResults(runtime, txId, expectedResults);
    }

    // Replace test. Parametrized test body

    struct TMoveReplaceTestCase {
        TString Tag;
        EMoveReplaceTestPathType SrcType;
        EMoveReplaceTestPathType DstType;
        // Whether the move-with-replace is expected to succeed.
        // When false, the combined transaction is expected to be rejected
        // and both Src and Dst paths should remain unchanged.
        bool ExpectSuccess = true;
    };

    void MoveReplaceTest(const TMoveReplaceTestCase& params) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableMoveColumnTable(true);
        runtime.GetAppData().FeatureFlags.SetEnableMoveWithColumnTableReplace(true);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        // to accommodate automatic sysviews creation
        ui64 initialPathCount = DescribePath(runtime, "/MyRoot").GetPathDescription().GetDomainDescription().GetPathsInside();

        // Create Src and Dst objects, move Src over Dst, check the result.
        // Prepare phase.
        const auto& dstCreateOp = PathCreateOp(params.DstType);
        const auto& srcCreateOp = PathCreateOp(params.SrcType);

        TestCreateObject(dstCreateOp, runtime, ++txId, "/MyRoot", "Dst");
        TestCreateObject(srcCreateOp, runtime, ++txId, "/MyRoot", "Src");
        env.TestWaitNotification(runtime, {txId - 1, txId});

        // database contains both src and dst paths and shards
        TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
            NLs::ChildrenCount(3),
            NLs::PathsInsideDomain(initialPathCount + dstCreateOp.PathCount + srcCreateOp.PathCount),
            NLs::ShardsInsideDomain(dstCreateOp.ShardCount + srcCreateOp.ShardCount),
        });

        TLocalPathId movedTablePathId = GetNextLocalPathId(runtime, txId);

        TVector<TExpectedResult> expectedResults;
        if (params.ExpectSuccess) {
            expectedResults = {{NKikimrScheme::StatusAccepted}};
        } else {
            expectedResults = {{NKikimrScheme::StatusPreconditionFailed, NKikimrScheme::StatusNameConflict}};
        }

        // Test body.
        const TString srcPath = "/MyRoot/Src" + srcCreateOp.PathSuffix;
        const TString dstPath = "/MyRoot/Dst" + dstCreateOp.PathSuffix;
        TestMoveReplace(runtime, ++txId, srcPath, dstPath, expectedResults);
        env.TestWaitNotification(runtime, txId);

        // Result check phase.
        if (params.ExpectSuccess) {
            // dst shards should be removed
            env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets + dstCreateOp.ShardCount));

            // src path should be removed
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Src"), {NLs::PathNotExist});

            // dst should exist and be the Src
            {
                const auto& dst = DescribePath(runtime, "/MyRoot/Dst");
                TestDescribeResult(dst, {
                    NLs::PathExist,
                    NLs::PathIdEqual(movedTablePathId),
                    //FIXME: NLs::PathVersionEqual(5),
                });
                TestDescribeResult(dst, srcCreateOp.CreateIdentityChecks("Dst"));
            }

            // database should contain only new dst, no traces of src
            TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
                NLs::ChildrenCount(2),  // .sys + Dst
                NLs::PathsInsideDomain(initialPathCount + srcCreateOp.PathCount),
                NLs::ShardsInsideDomain(srcCreateOp.ShardCount)
            });

        } else {
            // The combined transaction should be rejected atomically,
            // leaving both Src and Dst paths (and their shards) unchanged.

            // both src and dst paths should remain unchanged
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Src"), srcCreateOp.CreateIdentityChecks("Src"));
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Dst"), dstCreateOp.CreateIdentityChecks("Dst"));

            // database should still contain both src and dst paths and shards
            TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
                NLs::ChildrenCount(3),
                NLs::PathsInsideDomain(initialPathCount + dstCreateOp.PathCount + srcCreateOp.PathCount),
                NLs::ShardsInsideDomain(dstCreateOp.ShardCount + srcCreateOp.ShardCount),
            });
        }
    }

    // MoveReplace test. Parametrized test

    // Whether a move-with-replace of Src over Dst is expected to succeed.
    //
    // All table-like objects can be moved over each other (successful replace).
    //
    // Directory is not a table: it cannot be moved, and a table cannot be moved
    // over it, so every combination involving a directory is expected to fail.
    bool ExpectMoveReplaceSuccess(EMoveReplaceTestPathType srcType, EMoveReplaceTestPathType dstType) {
        if (srcType == EMoveReplaceTestPathType::Directory || dstType == EMoveReplaceTestPathType::Directory) {
            return false;
        }
        // An index impl table is an internal object of another table's index:
        // it cannot be moved, and a table cannot be moved over it.
        if (srcType == EMoveReplaceTestPathType::RowTableIndexImplTable ||
                dstType == EMoveReplaceTestPathType::RowTableIndexImplTable) {
            return false;
        }
        return true;
    }

    struct TTestRegistration_MoveReplace {
        TTestRegistration_MoveReplace() {
            static std::vector<TString> TestNames;

            const auto allTypes = GetEnumAllValues<EMoveReplaceTestPathType>();

            auto addTest = [&](const TMoveReplaceTestCase& param) {
                TestNames.emplace_back(TStringBuilder() << "Move-" << param.Tag);
                TCurrentTest::AddTest(
                    TestNames.back().c_str(),
                    std::bind(std::bind(MoveReplaceTest, param), std::placeholders::_1),
                    /*forceFork*/ false
                );
            };

            // Iterate over all src/dst combinations, expecting success or failure
            // according to the actual product behavior.
            for (const auto srcType : allTypes) {
                for (const auto dstType : allTypes) {
                    addTest({
                        .Tag = TStringBuilder() << srcType << "-over-" << dstType,
                        .SrcType = srcType,
                        .DstType = dstType,
                        .ExpectSuccess = ExpectMoveReplaceSuccess(srcType, dstType),
                    });
                }
            }
        }
    };
    static TTestRegistration_MoveReplace testRegistration_MoveReplace;


    Y_UNIT_TEST(Replace2) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Src"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Sync"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "Async"
              KeyColumnNames: ["value1"]
              Type: EIndexTypeGlobalAsync
            }
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 5;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Dst"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(3),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(4)});

        TLocalPathId movedTablePathId = GetNextLocalPathId(runtime, txId);
        {
            ++txId;
            auto first = DropTableRequest(txId,  "/MyRoot", "Dst");
            auto second = MoveTableRequest(txId,  "/MyRoot/Src", "/MyRoot/Dst");
            auto combination = CombineSchemeTransactions({first, second});
            AsyncSend(runtime, TTestTxConfig::SchemeShard, combination);
            TestModificationResult(runtime, txId);
            env.TestWaitNotification(runtime, txId);

            expectedDomainPaths -= 1;
        }

        env.TestWaitTabletDeletion(runtime, TTestTxConfig::FakeHiveTablets + 3);


        TestDescribeResult(DescribePath(runtime, "/MyRoot/Src"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dst"),
                           {NLs::IsTable,
                            NLs::PathIdEqual(movedTablePathId),
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("Dst", {"key", "value0", "value1"}, {}, {"key"}),
                            NLs::IndexesCount(2)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dst/Sync", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexKeys({"value0"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dst/Async", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalAsync),
                            NLs::IndexKeys({"value1"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Src"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Sync"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "Async"
              KeyColumnNames: ["value1"]
              Type: EIndexTypeGlobalAsync
            }
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 5;

        movedTablePathId = GetNextLocalPathId(runtime, txId);
        {
            ++txId;
            auto first = DropTableRequest(txId,  "/MyRoot", "Dst");
            auto second = MoveTableRequest(txId,  "/MyRoot/Src", "/MyRoot/Dst");
            auto combination = CombineSchemeTransactions({first, second});
            AsyncSend(runtime, TTestTxConfig::SchemeShard, combination);
            TestModificationResult(runtime, txId);
            env.TestWaitNotification(runtime, txId);

            expectedDomainPaths -= 5;
        }

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+3));

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Src"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dst"),
                           {NLs::IsTable,
                            NLs::PathIdEqual(movedTablePathId),
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("Dst", {"key", "value0", "value1"}, {}, {"key"}),
                            NLs::IndexesCount(2)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dst/Sync", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexKeys({"value0"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dst/Async", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalAsync),
                            NLs::IndexKeys({"value1"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});
    }

    Y_UNIT_TEST(ReplaceWithDifferentIndexNames) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Src"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "SrcSync"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "SrcAsync"
              KeyColumnNames: ["value1"]
              Type: EIndexTypeGlobalAsync
            }
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 5;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Dst"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "DstSync"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "DstAsync"
              KeyColumnNames: ["value1"]
              Type: EIndexTypeGlobalAsync
            }
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 5;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(3),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(6)});

        TLocalPathId movedTablePathId = GetNextLocalPathId(runtime, txId);
        {
            ++txId;
            auto first = DropTableRequest(txId, "/MyRoot", "Dst");
            auto second = MoveTableRequest(txId, "/MyRoot/Src", "/MyRoot/Dst");
            auto combination = CombineSchemeTransactions({first, second});
            AsyncSend(runtime, TTestTxConfig::SchemeShard, combination);
            TestModificationResult(runtime, txId);
            env.TestWaitNotification(runtime, txId);

            expectedDomainPaths -= 5;
        }

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets + 3, TTestTxConfig::FakeHiveTablets + 6));

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Src"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dst"),
                           {NLs::IsTable,
                            NLs::PathIdEqual(movedTablePathId),
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("Dst", {"key", "value0", "value1"}, {}, {"key"}),
                            NLs::IndexesCount(2)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dst/SrcSync", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexKeys({"value0"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dst/SrcAsync", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalAsync),
                            NLs::IndexKeys({"value1"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dst/DstSync", true, true, true),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dst/DstAsync", true, true, true),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});
    }


    Y_UNIT_TEST(Chain) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Sync"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "Async"
              KeyColumnNames: ["value1"]
              Type: EIndexTypeGlobalAsync
            }

        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 5;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Sync"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "Async"
              KeyColumnNames: ["value1"]
              Type: EIndexTypeGlobalAsync
            }
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 5;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(3),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(6)});

        ++txId;
        auto first = MoveTableRequest(txId,  "/MyRoot/table2", "/MyRoot/table3");
        auto second = MoveTableRequest(txId,  "/MyRoot/table1", "/MyRoot/table2");
        auto combination = CombineSchemeTransactions({first, second});
        AsyncSend(runtime, TTestTxConfig::SchemeShard, combination);
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/table1"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/table2"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("table2", {"key", "value0", "value1"}, {}, {"key"})});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/table3"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("table3", {"key", "value0", "value1"}, {}, {"key"})});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(3),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(6)});
    }

    Y_UNIT_TEST(OneTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");

        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table", {"key", "value"}, {}, {"key"}),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(1)});


        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/TableMove");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableMove"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("TableMove", {"key", "value"}, {}, {"key"}),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(1)});

        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "TableMove" Columns { Name: "add" Type: "Utf8" })");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableMove"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(6),
                            NLs::CheckColumns("TableMove", {"key", "value", "add"}, {}, {"key"}),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(1)});

        TestMoveTable(runtime, ++txId, "/MyRoot/TableMove", "/MyRoot/TableMoveTwice");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableMoveTwice"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(8),
                            NLs::CheckColumns("TableMoveTwice", {"key", "value", "add"}, {}, {"key"}),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(1)});

        TestCopyTable(runtime, ++txId, "/MyRoot", "TableCopy", "/MyRoot/TableMoveTwice");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableCopy"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("TableCopy", {"key", "value", "add"}, {}, {"key"}),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(2)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(3),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(2)});

        TestMoveTable(runtime, ++txId, "/MyRoot/TableCopy", "/MyRoot/TableCopyMove");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableCopyMove"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("TableCopyMove", {"key", "value", "add"}, {}, {"key"}),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(2)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(3),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(2)});

        TestDropTable(runtime, ++txId, "/MyRoot", "TableCopyMove");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths -= 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomainOneOf({1, 2})});

        TestDropTable(runtime, ++txId, "/MyRoot", "TableMoveTwice");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths -= 1;

        env.TestWaitTabletDeletion(runtime, {72075186233409546, 72075186233409547});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(1),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(0)});
    }

    Y_UNIT_TEST(ResetCachedPath) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // split table to cache current path
        TestSplitTable(runtime, ++txId, "/MyRoot/Table", Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary {
                KeyPrefix {
                    Tuple { Optional { Uint32: 2 } }
                }
            }
        )", TTestTxConfig::FakeHiveTablets));
        env.TestWaitNotification(runtime, txId);

        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/TableMove");
        env.TestWaitNotification(runtime, txId);

        // another split to override path with a previously cached value
        TestSplitTable(runtime, ++txId, "/MyRoot/TableMove", Sprintf(R"(
            SourceTabletId: %lu
            SourceTabletId: %lu
        )", TTestTxConfig::FakeHiveTablets + 1, TTestTxConfig::FakeHiveTablets + 2));
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TableMove"
            Columns { Name: "add" Type: "Utf8" }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(Index) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Sync"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "Async"
              KeyColumnNames: ["value1"]
              Type: EIndexTypeGlobalAsync
            }
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 5;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table", {"key", "value0", "value1", "valueFloat"}, {}, {"key"}),
                            NLs::IndexesCount(2)});

        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/TableMove");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableMove"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("TableMove", {"key", "value0", "value1", "valueFloat"}, {}, {"key"})});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableMove/Sync", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexKeys({"value0"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableMove/Async", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalAsync),
                            NLs::IndexKeys({"value1"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});
    }

    Y_UNIT_TEST(MoveIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Sync"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "Async"
              KeyColumnNames: ["value1"]
              Type: EIndexTypeGlobalAsync
            }
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 5;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table", {"key", "value0", "value1", "valueFloat"}, {}, {"key"}),
                            NLs::IndexesCount(2)});

        SetEnableMoveIndex(runtime, env, TTestTxConfig::SchemeShard, false);

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "Sync", "MovedSync", false, {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, txId);

        SetEnableMoveIndex(runtime, env, TTestTxConfig::SchemeShard, true);

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "Sync", "MovedSync", false);
        env.TestWaitNotification(runtime, txId);

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "Async", "MovedAsync", false);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("Table", {"key", "value0", "value1", "valueFloat"}, {}, {"key"})});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/MovedSync", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexKeys({"value0"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/MovedAsync", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalAsync),
                            NLs::IndexKeys({"value1"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});
    }

    Y_UNIT_TEST(MoveIndexSameDst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMoveIndex(true));
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Sync"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "Async"
              KeyColumnNames: ["value1"]
              Type: EIndexTypeGlobalAsync
            }
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 5;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table", {"key", "value0", "value1", "valueFloat"}, {}, {"key"}),
                            NLs::IndexesCount(2)});

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "Sync", "Sync", true, {NKikimrScheme::StatusInvalidParameter});
        env.TestWaitNotification(runtime, txId);

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "Async", "Async", true, {NKikimrScheme::StatusInvalidParameter});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table", {"key", "value0", "value1", "valueFloat"}, {}, {"key"})});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/Sync", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexKeys({"value0"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/Async", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalAsync),
                            NLs::IndexKeys({"value1"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});
    }

    Y_UNIT_TEST(MoveIndexDoesNonExisted) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMoveIndex(true));
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Sync"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "Async"
              KeyColumnNames: ["value1"]
              Type: EIndexTypeGlobalAsync
            }
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 5;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table", {"key", "value0", "value1", "valueFloat"}, {}, {"key"}),
                            NLs::IndexesCount(2)});

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "BlaBla", "Sync", true, {NKikimrScheme::StatusPathDoesNotExist});
        env.TestWaitNotification(runtime, txId);

        TestMoveIndex(runtime, ++txId, "/MyRoot/TableBlaBla", "Async", "Async", false, {NKikimrScheme::StatusPathDoesNotExist});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table", {"key", "value0", "value1", "valueFloat"}, {}, {"key"})});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/Sync", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexKeys({"value0"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/Async", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalAsync),
                            NLs::IndexKeys({"value1"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});
    }

    Y_UNIT_TEST(MoveIntoBuildingIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMoveIndex(true));
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "SomeIndex"
              KeyColumnNames: ["value1"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        AsyncBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "Sync", {"value0"});

        TVector<THolder<IEventHandle>> suppressed;
        auto id = txId;

        auto observer = SetSuppressObserver(runtime, suppressed, TEvDataShard::TEvBuildIndexCreateRequest::EventType);

        WaitForSuppressed(runtime, suppressed, 1, observer);

        {
            TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "Sync", "MovedSync", false, {NKikimrScheme::StatusMultipleModifications});
            env.TestWaitNotification(runtime, txId);
        }

        {
            TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "SomeIndex", "Sync", false, {NKikimrScheme::StatusMultipleModifications});
            env.TestWaitNotification(runtime, txId);
        }

        for (auto &msg : suppressed) {
            runtime.Send(msg.Release());
        }

        suppressed.clear();

        env.TestWaitNotification(runtime, id);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(6),
                            NLs::CheckColumns("Table", {"key", "value0", "value1", "valueFloat"}, {}, {"key"}),
                            NLs::IndexesCount(2)});
    }

    Y_UNIT_TEST(ReplaceVectorIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestBuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "index1", {"embedding"});
        env.TestWaitNotification(runtime, txId);

        TestBuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "index2", {"prefix", "embedding"});
        env.TestWaitNotification(runtime, txId);

        // Each consistent vector build bumps the path version once more in
        // PrepareVectorIndex: 3 (create) + 2 * 4 (two builds) = 11.
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathExist, NLs::PathVersionEqual(11), NLs::IndexesCount(2)});

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "index2", "index1", true);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/index2"), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathExist, NLs::IndexesCount(1)});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/index1/indexImplPrefixTable"),
            { NLs::PathExist, NLs::CheckColumns(PrefixTable, {"prefix", IdColumn}, {}, {"prefix", IdColumn}, true) });
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/index1/indexImplLevelTable"),
            { NLs::PathExist, NLs::CheckColumns(LevelTable, {ParentColumn, IdColumn, CentroidColumn}, {}, {ParentColumn, IdColumn}, true) });
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/index1/indexImplPostingTable"),
            { NLs::PathExist, NLs::CheckColumns(PostingTable, {ParentColumn, "key"}, {}, {ParentColumn, "key"}, true) });

        // Replace again - it previously crashed here when Dec/IncAliveChildren were incorrect

        TestBuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "index2", {"prefix", "embedding"});
        env.TestWaitNotification(runtime, txId);

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "index2", "index1", true);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/index2"), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathExist, NLs::IndexesCount(1)});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/index1/indexImplPrefixTable"),
            { NLs::PathExist, NLs::CheckColumns(PrefixTable, {"prefix", IdColumn}, {}, {"prefix", IdColumn}, true) });
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/index1/indexImplLevelTable"),
            { NLs::PathExist, NLs::CheckColumns(LevelTable, {ParentColumn, IdColumn, CentroidColumn}, {}, {ParentColumn, IdColumn}, true) });
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/index1/indexImplPostingTable"),
            { NLs::PathExist, NLs::CheckColumns(PostingTable, {ParentColumn, "key"}, {}, {ParentColumn, "key"}, true) });

        // Drop - it also crashed here when the sequence wasn't moved correctly

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            IndexName: "index1"
        )");
        env.TestWaitNotification(runtime, txId);
    }


    void MoveTableWithIndex(
        const TString& indexDescription,
        NKikimrSchemeOp::EIndexType expectedIndexType,
        const TVector<TString>& indexKeyColumns)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "embedding" Type: "String" }
              Columns { Name: "prefix" Type: "String" }
              Columns { Name: "value" Type: "Utf8" }
              Columns { Name: "json" Type: "Json" }
              KeyColumnNames: ["key"]
            }
            %s
        )", indexDescription.c_str()));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable, NLs::IndexesCount(1)});

        auto preMoveDomainDesc = DescribePath(runtime, "/MyRoot");
        const ui64 expectedDomainPaths =
            preMoveDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();
        const ui64 expectedDomainShards =
            preMoveDomainDesc.GetPathDescription().GetDomainDescription().GetShardsInside();

        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/TableMove");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableMove"),
                           {NLs::IsTable, NLs::IndexesCount(1)});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TableMove/index", true, true),
                           {NLs::PathExist,
                            NLs::IndexType(expectedIndexType),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
                            NLs::IndexKeys(indexKeyColumns)});

        for (const auto& implTable : NTableIndex::GetImplTables(expectedIndexType, indexKeyColumns)) {
            TestDescribeResult(
                DescribePrivatePath(runtime,
                    TString::Join("/MyRoot/TableMove/index/", implTable), true, true),
                {NLs::PathExist, NLs::IsTable});
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(expectedDomainShards)});
    }

    Y_UNIT_TEST(MoveTableWithGlobalSyncIndex) {
        MoveTableWithIndex(R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
              Type: EIndexTypeGlobal
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobal,
        {"value"});
    }

    Y_UNIT_TEST(MoveTableWithGlobalAsyncIndex) {
        MoveTableWithIndex(R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
              Type: EIndexTypeGlobalAsync
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobalAsync,
        {"value"});
    }

    Y_UNIT_TEST(MoveTableWithGlobalUniqueIndex) {
        MoveTableWithIndex(R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
              Type: EIndexTypeGlobalUnique
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobalUnique,
        {"value"});
    }

    Y_UNIT_TEST(MoveTableWithGlobalVectorKmeansTreeIndex) {
        MoveTableWithIndex(R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["embedding"]
              Type: EIndexTypeGlobalVectorKmeansTree
              VectorIndexKmeansTreeDescription {
                Settings {
                  settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_FLOAT
                    vector_dimension: 1024
                  }
                  clusters: 4
                  levels: 5
                }
              }
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree,
        {"embedding"});
    }

    Y_UNIT_TEST(MoveTableWithGlobalVectorKmeansTreePrefixIndex) {
        MoveTableWithIndex(R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["prefix", "embedding"]
              Type: EIndexTypeGlobalVectorKmeansTree
              VectorIndexKmeansTreeDescription {
                Settings {
                  settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_FLOAT
                    vector_dimension: 1024
                  }
                  clusters: 4
                  levels: 5
                }
              }
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree,
        {"prefix", "embedding"});
    }

    Y_UNIT_TEST(MoveTableWithGlobalFulltextPlainIndex) {
        MoveTableWithIndex(R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
              Type: EIndexTypeGlobalFulltextPlain
              FulltextIndexDescription {
                Settings {
                  columns: {
                    column: "value"
                    analyzers: {
                      tokenizer: STANDARD
                      use_filter_lowercase: true
                    }
                  }
                }
              }
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain,
        {"value"});
    }

    Y_UNIT_TEST(MoveTableWithGlobalFulltextRelevanceIndex) {
        MoveTableWithIndex(R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
              Type: EIndexTypeGlobalFulltextRelevance
              FulltextIndexDescription {
                Settings {
                  columns: {
                    column: "value"
                    analyzers: {
                      tokenizer: STANDARD
                      use_filter_lowercase: true
                    }
                  }
                }
              }
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance,
        {"value"});
    }

    Y_UNIT_TEST(MoveTableWithGlobalJsonIndex) {
        MoveTableWithIndex(R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["json"]
              Type: EIndexTypeGlobalJson
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobalJson,
        {"json"});
    }

    Y_UNIT_TEST(MoveTableWithGlobalJsonRowIdAutoProvisionIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto& ff = runtime.GetAppData().FeatureFlags;
        ff.SetEnableJsonIndex(true);
        ff.SetEnableFulltextIndex(true);
        ff.SetEnableAddUniqueIndex(true);
        ff.SetEnableUniqConstraint(true);

        // Table with Utf8 PK - no __ydb_row_id yet; build will auto-provision it.
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "texts"
            Columns { Name: "pk"   Type: "Utf8" NotNull: true }
            Columns { Name: "data" Type: "Json" }
            KeyColumnNames: ["pk"]
        )");
        env.TestWaitNotification(runtime, txId);

        {
            Ydb::Table::TableIndex index;
            index.set_name("json_idx");
            index.add_index_columns("data");
            index.mutable_global_json_index();
            TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/texts", index);
        }
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/texts"),
                           {NLs::IsTable, NLs::IndexesCount(2)});

        auto preMoveDomainDesc = DescribePath(runtime, "/MyRoot");
        // Wait until temporary index build tablets are actually deleted.
        // 5 shards: main table + JSON index impl + 2 uniform shards of the auto-provisioned
        // unique index over __ydb_row_id + root.
        const ui64 expectedDomainShards = 5;
        for (int i = 0; i < 5; i++) {
            if (preMoveDomainDesc.GetPathDescription().GetDomainDescription().GetShardsInside() != expectedDomainShards) {
                runtime.SimulateSleep(TDuration::Seconds(1));
            }
            preMoveDomainDesc = DescribePath(runtime, "/MyRoot");
        }
        UNIT_ASSERT_VALUES_EQUAL(preMoveDomainDesc.GetPathDescription().GetDomainDescription().GetShardsInside(), expectedDomainShards);
        const ui64 expectedDomainPaths =
            preMoveDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestMoveTable(runtime, ++txId, "/MyRoot/texts", "/MyRoot/texts_moved");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/texts"), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/texts_moved"),
                           {NLs::IsTable, NLs::IndexesCount(2)});

        // json_idx must preserve UseRowIdAsDocId=true through the move.
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/texts_moved/json_idx"), {
            NLs::PathExist,
            NLs::IndexType(ff.GetEnableCompactFulltextIndex()
                ? NKikimrSchemeOp::EIndexTypeGlobalJsonCompact
                : NKikimrSchemeOp::EIndexTypeGlobalJson),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
        {
            const auto d = DescribePrivatePath(runtime, "/MyRoot/texts_moved/json_idx");
            const auto& ti = d.GetPathDescription().GetTableIndex();
            UNIT_ASSERT_C(ti.HasFulltextIndexDescription(),
                "json_idx after move: FulltextIndexDescription must be set");
            UNIT_ASSERT_C(ti.GetFulltextIndexDescription().GetUseRowIdAsDocId(),
                "json_idx after move: UseRowIdAsDocId must be preserved through MoveTable");
        }

        {
            const auto d = DescribePrivatePath(runtime, "/MyRoot/texts_moved/json_idx/" + TString(NTableIndex::ImplTable));
            TestDescribeResult(d, { NLs::PathExist });
            if (ff.GetEnableCompactFulltextIndex()) {
                TestDescribeResult(d, { NLs::CheckColumns(TString(NTableIndex::ImplTable),
                    { NTableIndex::NFulltext::TokenColumn, NTableIndex::NFulltext::GenColumn, NTableIndex::NFulltext::MaxIdColumn, NTableIndex::NFulltext::AddedColumn, NTableIndex::NFulltext::SegmentColumn },
                    {},
                    { NTableIndex::NFulltext::TokenColumn, NTableIndex::NFulltext::GenColumn, NTableIndex::NFulltext::MaxIdColumn },
                    /*strictCount=*/ true) });
            } else {
                TestDescribeResult(d, { NLs::CheckColumns(TString(NTableIndex::ImplTable),
                    { NTableIndex::NFulltext::TokenColumn, NTableIndex::NFulltext::RowIdColumn },
                    {},
                    { NTableIndex::NFulltext::TokenColumn, NTableIndex::NFulltext::RowIdColumn },
                    /*strictCount=*/ true) });
            }
        }

        // Auto-provisioned unique index must have been moved.
        TestDescribeResult(DescribePrivatePath(runtime,
                TStringBuilder() << "/MyRoot/texts_moved/" << NTableIndex::NFulltext::RowIdUniqueIndexName), {
            NLs::PathExist,
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalUnique),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(expectedDomainShards)});
    }

    Y_UNIT_TEST(MoveTableWithGlobalJsonRowIdManualInfraIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto& ff = runtime.GetAppData().FeatureFlags;
        ff.SetEnableJsonIndex(true);
        ff.SetEnableFulltextIndex(true);
        ff.SetEnableAddUniqueIndex(true);
        ff.SetEnableUniqConstraint(true);

        // Table with Utf8 PK + explicit __ydb_row_id + user-created unique index.
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
                Name: "texts"
                Columns { Name: "pk"   Type: "Utf8"   NotNull: true }
                Columns { Name: "data" Type: "Json" }
                Columns { Name: "%s"   Type: "Uint64" NotNull: true }
                KeyColumnNames: ["pk"]
            }
            IndexDescription {
                Name: "uniq_rowid"
                KeyColumnNames: ["%s"]
                Type: EIndexTypeGlobalUnique
            }
        )", NTableIndex::NFulltext::RowIdColumn, NTableIndex::NFulltext::RowIdColumn));
        env.TestWaitNotification(runtime, txId);

        {
            Ydb::Table::TableIndex index;
            index.set_name("json_idx");
            index.add_index_columns("data");
            index.mutable_global_json_index();
            TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/texts", index);
        }
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/texts"),
                           {NLs::IsTable, NLs::IndexesCount(2)});

        auto preMoveDomainDesc = DescribePath(runtime, "/MyRoot");
        // Wait until tablets are actually deleted
        const ui64 expectedDomainShards = 4;
        for (int i = 0; i < 5; i++) {
            if (preMoveDomainDesc.GetPathDescription().GetDomainDescription().GetShardsInside() != expectedDomainShards) {
                runtime.SimulateSleep(TDuration::Seconds(1));
            }
            preMoveDomainDesc = DescribePath(runtime, "/MyRoot");
        }
        UNIT_ASSERT_VALUES_EQUAL(preMoveDomainDesc.GetPathDescription().GetDomainDescription().GetShardsInside(), expectedDomainShards);
        const ui64 expectedDomainPaths =
            preMoveDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestMoveTable(runtime, ++txId, "/MyRoot/texts", "/MyRoot/texts_moved");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/texts"), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/texts_moved"),
                           {NLs::IsTable, NLs::IndexesCount(2)});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/texts_moved/json_idx"), {
            NLs::PathExist,
            NLs::IndexType(ff.GetEnableCompactFulltextIndex()
                ? NKikimrSchemeOp::EIndexTypeGlobalJsonCompact
                : NKikimrSchemeOp::EIndexTypeGlobalJson),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
        {
            const auto d = DescribePrivatePath(runtime, "/MyRoot/texts_moved/json_idx");
            const auto& ti = d.GetPathDescription().GetTableIndex();
            UNIT_ASSERT_C(ti.HasFulltextIndexDescription(),
                "json_idx after move: FulltextIndexDescription must be set");
            UNIT_ASSERT_C(ti.GetFulltextIndexDescription().GetUseRowIdAsDocId(),
                "json_idx after move: UseRowIdAsDocId must be preserved through MoveTable");
        }

        {
            const auto d = DescribePrivatePath(runtime, "/MyRoot/texts_moved/json_idx/" + TString(NTableIndex::ImplTable));
            TestDescribeResult(d, { NLs::PathExist });
            if (ff.GetEnableCompactFulltextIndex()) {
                TestDescribeResult(d, { NLs::CheckColumns(TString(NTableIndex::ImplTable),
                    { NTableIndex::NFulltext::TokenColumn, NTableIndex::NFulltext::GenColumn, NTableIndex::NFulltext::MaxIdColumn, NTableIndex::NFulltext::AddedColumn, NTableIndex::NFulltext::SegmentColumn },
                    {},
                    { NTableIndex::NFulltext::TokenColumn, NTableIndex::NFulltext::GenColumn, NTableIndex::NFulltext::MaxIdColumn },
                    /*strictCount=*/ true) });
            } else {
                TestDescribeResult(d, { NLs::CheckColumns(TString(NTableIndex::ImplTable),
                    { NTableIndex::NFulltext::TokenColumn, NTableIndex::NFulltext::RowIdColumn },
                    {},
                    { NTableIndex::NFulltext::TokenColumn, NTableIndex::NFulltext::RowIdColumn },
                    /*strictCount=*/ true) });
            }
        }

        // User-created unique index must have been moved.
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/texts_moved/uniq_rowid"), {
            NLs::PathExist,
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalUnique),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });

        // Auto-provision index must NOT exist on the moved table (user infra was reused).
        TestDescribeResult(DescribePrivatePath(runtime,
                TStringBuilder() << "/MyRoot/texts_moved/" << NTableIndex::NFulltext::RowIdUniqueIndexName), {
            NLs::PathNotExist,
        });

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(expectedDomainShards)});
    }

    Y_UNIT_TEST(AsyncIndexWithSyncInFly) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "indexed" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndex"
              KeyColumnNames: ["indexed"]
              Type: EIndexTypeGlobalAsync
            }
        )");
        env.TestWaitNotification(runtime, txId);

        using namespace NKikimr::NMiniKQL;

        bool NoActiveZone = false;
        TFakeDataReq req1(runtime, ++txId, "/MyRoot/Table",
                            R"(
                            (
                                (let row1 '( '('key (Uint64 '1)) ))
                                (let myUpd '( '('indexed (Uint64 '111)) ))
                                (let ret (AsList
                                    (UpdateRow '/MyRoot/Table row1 myUpd)
                                ))
                                (return ret)
                            )
                            )");
        IEngineFlat::EStatus status1 = req1.Propose(false, NoActiveZone);
        UNIT_ASSERT_VALUES_EQUAL_C(status1, IEngineFlat::EStatus::Unknown, "This Tx should be accepted and wait for Plan");
        UNIT_ASSERT(req1.GetErrors().empty());

        {
            TVector<THolder<IEventHandle>> suppressed;
            auto defObserver = SetSuppressObserver(runtime, suppressed, NDataShard::TEvChangeExchange::EvApplyRecords);

            req1.Plan(TTestTxConfig::Coordinator);

            WaitForSuppressed(runtime, suppressed, 1, defObserver);
            UNIT_ASSERT(suppressed.size() == 1);
        }

        {
            AsyncMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/TableMove");

            TDispatchOptions opts;
            opts.FinalEvents.emplace_back(TDispatchOptions::TFinalEventCondition(NDataShard::TEvChangeExchange::EvStatus, 2));
            runtime.DispatchEvents(opts);

            env.TestWaitNotification(runtime, txId);
        }

        // Check result
        {
            NKikimrMiniKQL::TResult result;
            TString err;
            ui32 status = LocalMiniKQL(runtime, TTestTxConfig::FakeHiveTablets, R"(
            (
                (let range '( '('indexed (Uint64 '0) (Void) )  '('key (Uint64 '0) (Void) )))
                (let columns '('key 'indexed) )
                (let result (SelectRange '__user__indexImplTable range columns '()))
                (return (AsList (SetResult 'Result result) ))
            )
            )", result, err);

            UNIT_ASSERT_VALUES_EQUAL_C(static_cast<NKikimrProto::EReplyStatus>(status), NKikimrProto::OK, err);
            UNIT_ASSERT_VALUES_EQUAL(err, "");

            NKqp::CompareYson(R"([[[[[["111"];["1"]]];%false]]])", result);
        }
    }

    Y_UNIT_TEST(MoveMigratedTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
                Name: "USER_0"
        )");
        TestAlterSubDomain(runtime, ++txId, "/MyRoot", R"(
                Name: "USER_0"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot/USER_0", R"(
                Name: "Table"
                Columns { Name: "key"   Type: "Uint64" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
        )");

        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::ChildrenCount(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table", {"key", "value"}, {}, {"key"})});

        TestUpgradeSubDomain(runtime, ++txId, "/MyRoot", "USER_0");
        env.TestWaitNotification(runtime, txId);

        TestUpgradeSubDomainDecision(runtime, ++txId,  "/MyRoot", "USER_0", NKikimrSchemeOp::TUpgradeSubDomain::Commit);
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER_0"),
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard)});

        TestMoveTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0/Table", "/MyRoot/USER_0/TableMove");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0/Table"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0/TableMove"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("TableMove", {"key", "value"}, {}, {"key"})});

        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0/TableMove"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(5),
                            NLs::CheckColumns("TableMove", {"key", "value"}, {}, {"key"})});
    }

    Y_UNIT_TEST(MoveOldTableWithIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.GetAppData().DisableRichTableDescriptionForTest = true;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "ByValue"
              KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/TableMove");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(MoveTableWithSequence) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" DefaultFromSequence: "myseq" }
              Columns { Name: "value" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            SequenceDescription {
                Name: "myseq"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        i64 value = DoNextVal(runtime, "/MyRoot/Table/myseq");
        UNIT_ASSERT_VALUES_EQUAL(value, 1);

        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/TableMove");
        env.TestWaitNotification(runtime, txId);

        DoNextVal(runtime, "/MyRoot/Table/myseq", Ydb::StatusIds::SCHEME_ERROR);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/myseq"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathNotExist});

        auto tableMove = DescribePath(runtime, "/MyRoot/TableMove")
            .GetPathDescription()
            .GetTable();

        for (const auto& column: tableMove.GetColumns()) {
            if (column.GetName() == "key") {
                UNIT_ASSERT(column.HasDefaultFromSequence());
                UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromSequence(), "myseq");

                TestDescribeResult(DescribePath(runtime, "/MyRoot/TableMove/myseq", false, false, true, false),
                    {
                        NLs::SequenceName("myseq"),
                    }
                );
            }
        }

        value = DoNextVal(runtime, "/MyRoot/TableMove/myseq");
        UNIT_ASSERT_VALUES_EQUAL(value, 2);
    }

    /* Test that multiple bloom filter prefixes are preserved during CopyTable and MoveTable operations */
    Y_UNIT_TEST(CopyMovePreservesMultipleBloomPrefixes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        // Create source table with multiple bloom filter prefixes
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key1"       Type: "Utf8"}
            Columns { Name: "key2"       Type: "Uint32"}
            Columns { Name: "key3"       Type: "Utf8"}
            Columns { Name: "Value"      Type: "Utf8"}
            KeyColumnNames: ["key1", "key2", "key3"]
            PartitionConfig {
                ByKeyFilterPrefixes { PrefixLength: 1 }
                ByKeyFilterPrefixes { PrefixLength: 3 FalsePositiveProbability: 0.001 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Restart SchemeShard to trigger migration to scheme objects
        TActorId sender = runtime.AllocateEdgeActor();
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);

        // Wait deterministically for migration to complete by polling for scheme objects
        int retries = 10;
        while (retries--) {
            auto tableDescr = DescribePath(runtime, "/MyRoot/Table", true);
            const auto& table = tableDescr.GetPathDescription().GetTable();

            // Check if migration has completed (scheme objects exist)
            if (table.TableIndexesSize() == 2) {
                bool allReady = true;
                for (const auto& idx : table.GetTableIndexes()) {
                    if (idx.GetState() != NKikimrSchemeOp::EIndexStateReady) {
                        allReady = false;
                        break;
                    }
                }
                if (allReady) {
                    break; // Migration complete
                }
            }

            // Use SimulateSleep instead of manual DispatchEvents
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }

        // Verify source table has multiple bloom filter prefixes and scheme objects after migration
        NLocalIndexes::CheckRowTableBloomSchemeObjects(runtime, "/MyRoot/Table",
            {1, 3},
            {{"idx_bloom_1", {"key1"}}, {"idx_bloom_3", {"key1", "key2", "key3"}}});

        // Perform CopyTable operation
        TestCopyTable(runtime, ++txId, "/MyRoot", "TableCopy", "/MyRoot/Table");
        env.TestWaitNotification(runtime, txId);

        // Verify copied table has all bloom filter prefixes and scheme objects
        NLocalIndexes::CheckRowTableBloomSchemeObjects(runtime, "/MyRoot/TableCopy",
            {1, 3},
            {{"idx_bloom_1", {"key1"}}, {"idx_bloom_3", {"key1", "key2", "key3"}}});

        // Perform MoveTable operation on the copied table
        TestMoveTable(runtime, ++txId, "/MyRoot/TableCopy", "/MyRoot/TableMove");
        env.TestWaitNotification(runtime, txId);

        // Verify original copied table no longer exists
        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableCopy"),
                           {NLs::PathNotExist});

        // Verify moved table has all bloom filter prefixes and scheme objects
        NLocalIndexes::CheckRowTableBloomSchemeObjects(runtime, "/MyRoot/TableMove",
            {1, 3},
            {{"idx_bloom_1", {"key1"}}, {"idx_bloom_3", {"key1", "key2", "key3"}}});
    }


    Y_UNIT_TEST(MoveColumnTableWithLocalBloomIndexes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableMoveColumnTable(true);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot",
            NLocalIndexes::OlapTableWithBloomAndNgramIndexes("ColumnTable"));
        env.TestWaitNotification(runtime, txId);

        // Both local indexes are visible as scheme-object children before the move.
        NLocalIndexes::CheckOlapTableWithBloomAndNgramIndexesReady(runtime, "/MyRoot/ColumnTable");

        TestMoveTable(runtime, ++txId, "/MyRoot/ColumnTable", "/MyRoot/ColumnTableMoved");
        env.TestWaitNotification(runtime, txId);

        // Source is gone; destination has both index children.
        TestDescribeResult(DescribePath(runtime, "/MyRoot/ColumnTable"), {NLs::PathNotExist});
        NLocalIndexes::CheckOlapTableWithBloomAndNgramIndexesReady(runtime, "/MyRoot/ColumnTableMoved");
    }

    Y_UNIT_TEST(MoveIndexWithReplaceDestination) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMoveIndex(true));
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        // Create a table with multiple indexes
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index1"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "Index2"
              KeyColumnNames: ["value1"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 5;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Table", {"key", "value0", "value1"}, {}, {"key"}),
                            NLs::IndexesCount(2)});

        // Try to move Index1 to Index2 without replace_destination - should fail
        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "Index1", "Index2", false, {NKikimrScheme::StatusSchemeError});
        env.TestWaitNotification(runtime, txId);

        // Verify both original indexes still exist
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::IndexesCount(2)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/Index1", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexKeys({"value0"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/Index2", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexKeys({"value1"}),
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        // Now move Index1 to Index2 with replace_destination - should succeed
        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "Index1", "Index2", true);
        env.TestWaitNotification(runtime, txId);

        // Verify Index1 is gone and Index2 now has Index1's configuration
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(5),  // Version increased by 2: drop (4) + move (5)
                            NLs::IndexesCount(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/Index1", true, true, true),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/Index2", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexKeys({"value0"}),  // Index2 now has Index1's key columns
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});
     }

    Y_UNIT_TEST(MoveIndexWithStreamOnImplTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMoveIndex(true).EnableChangefeedsOnIndexTables(true));
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index1"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "Index2"
              KeyColumnNames: ["value1"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/Index1", R"(
            TableName: "indexImplTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "Index1", "Moved1", false, {{NKikimrScheme::StatusPreconditionFailed, "Cannot move index with cdc streams"}});
        env.TestWaitNotification(runtime, txId);

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "Index2", "Index1", true, {{NKikimrScheme::StatusPreconditionFailed, "Cannot replace index with cdc streams"}});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index1/indexImplTable/Stream"), {NLs::PathExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/Index2"), {NLs::PathExist});

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "Index2", "Moved2", false);
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/Moved2"), {NLs::PathExist});

        TestDropCdcStream(runtime, ++txId, "/MyRoot/Table/Index1", R"(
            TableName: "indexImplTable"
            StreamName: "Stream"
        )");
        env.TestWaitNotification(runtime, txId);

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "Index1", "Moved1", false);
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/Moved1"), {NLs::PathExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/Index1"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(MoveTableWithStreamOnIndexImplTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChangefeedsOnIndexTables(true));
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/Index", R"(
            TableName: "indexImplTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/Moved", {{NKikimrScheme::StatusPreconditionFailed, "Cannot move table with cdc streams"}});
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable/Stream"), {NLs::PathExist});

        TestDropCdcStream(runtime, ++txId, "/MyRoot/Table/Index", R"(
            TableName: "indexImplTable"
            StreamName: "Stream"
        )");
        env.TestWaitNotification(runtime, txId);

        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/Moved");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Moved/Index"), {NLs::PathExist});
    }

    Y_UNIT_TEST(LocalIndexConflictDropAndMoveSameIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "key0" Type: "Uint64" NotNull: true }
                Columns { Name: "value0" Type: "Utf8" }
                KeyColumnNames: "key0"
                Indexes {
                    Id: 1
                    Name: "Index1"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        FalsePositiveProbability: 0.01
                        ColumnIds: 2
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Try to drop and move the same index in one ALTER - should fail
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            AlterSchema {
                DropIndexes: ["Index1"]
                MoveIndex {
                    SourceName: "Index1"
                    DestinationName: "Index2"
                }
            }
        )", {NKikimrScheme::StatusSchemeError});
    }

    Y_UNIT_TEST(LocalIndexConflictMultipleMovesSameSource) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "key0" Type: "Uint64" NotNull: true }
                Columns { Name: "value0" Type: "Utf8" }
                KeyColumnNames: "key0"
                Indexes {
                    Id: 1
                    Name: "Index1"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        FalsePositiveProbability: 0.01
                        ColumnIds: 2
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Try to move the same index to multiple destinations - should fail
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            AlterSchema {
                MoveIndex {
                    SourceName: "Index1"
                    DestinationName: "Index2"
                }
                MoveIndex {
                    SourceName: "Index1"
                    DestinationName: "Index3"
                }
            }
        )", {NKikimrScheme::StatusSchemeError});

        // Try to move the same index to the same destination twice - should fail
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            AlterSchema {
                MoveIndex {
                    SourceName: "Index1"
                    DestinationName: "Index2"
                }
                MoveIndex {
                    SourceName: "Index1"
                    DestinationName: "Index2"
                }
            }
        )", {NKikimrScheme::StatusSchemeError});
    }

    Y_UNIT_TEST(LocalIndexConflictMoveDestinationConflictsWithUpsert) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "key0" Type: "Uint64" NotNull: true }
                Columns { Name: "value0" Type: "Utf8" }
                KeyColumnNames: "key0"
                Indexes {
                    Id: 1
                    Name: "Index1"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        FalsePositiveProbability: 0.01
                        ColumnIds: 2
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Try to move an index to a destination that's being upserted - should fail
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            AlterSchema {
                UpsertIndexes {
                    Name: "Index2"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        ColumnNames: ["value0"]
                        FalsePositiveProbability: 0.01
                    }
                }
                MoveIndex {
                    SourceName: "Index1"
                    DestinationName: "Index2"
                }
            }
        )", {NKikimrScheme::StatusSchemeError});
    }

    Y_UNIT_TEST(MoveTableWithMultiColumnStatistics) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            MultiColumnStatistics { Name: "s1" ColumnNames: "value" Types: COUNT_MIN_SKETCH }
        )");
        env.TestWaitNotification(runtime, txId);

        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/TableMove");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableMove", true, true), {
            NLs::PathExist,
            NLs::CheckMultiColumnStatistics("s1", {"value"}, {NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH}),
        });
    }

    Y_UNIT_TEST(MoveColumnTableWithMultiColumnStatistics) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableMoveColumnTable(true);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
            MultiColumnStatistics { Name: "s1" ColumnNames: "data" Types: COUNT_MIN_SKETCH }
        )");
        env.TestWaitNotification(runtime, txId);

        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/TableMove");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TableMove", true, true), {
            NLs::PathExist,
            NLs::CheckColumnTableMultiColumnStatistics("s1", {"data"}, {NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH}),
        });
    }

    Y_UNIT_TEST(MoveColumnTableWithTieringWhileDropInProgress) {
       TTestBasicRuntime runtime;
       TTestEnvOptions options;
       options.EnableTieringInColumnShard(true);
       options.RunFakeConfigDispatcher(true);
       TTestEnv env(runtime, options);
       runtime.GetAppData().FeatureFlags.SetEnableMoveColumnTable(true);
       ui64 txId = 100;

       // Create external data source for tiering.
       TestCreateExternalDataSource(runtime, ++txId, "/MyRoot", R"(
           Name: "Tier1"
           SourceType: "ObjectStorage"
           Location: "http://fake.fake/fake"
           Auth: {
               Aws: {
                   AwsAccessKeyIdSecretName: "secret"
                   AwsSecretAccessKeySecretName: "secret"
               }
           }
       )");
       env.TestWaitNotification(runtime, txId);

       // Create standalone column table with tiering configured.
       TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
           Name: "TableWithTiering"
           ColumnShardCount: 1
           Schema {
               Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
               Columns { Name: "data" Type: "Utf8" }
               KeyColumnNames: "timestamp"
           }
           TtlSettings {
               Enabled: {
                   ColumnName: "timestamp"
                   ColumnUnit: UNIT_AUTO
                   Tiers: {
                       ApplyAfterSeconds: 360
                       EvictToExternalStorage {
                           Storage: "/MyRoot/Tier1"
                       }
                   }
               }
           }
       )");
       env.TestWaitNotification(runtime, txId);

       // Verify the table was created with tiering.
       TestLs(runtime, "/MyRoot/TableWithTiering", false, NLs::All(
           NLs::HasColumnTableTtlSettingsTier("timestamp", TDuration::Seconds(360), "/MyRoot/Tier1")));

       // Start drop operation but block it at the planning stage.
       const ui64 dropTxId = ++txId;
       TBlockEvents<TEvTxProcessing::TEvPlanStep> blockedPlan(runtime, [dropTxId](const auto& ev) {
           const auto& record = ev->Get()->Record;
           for (const auto& tx : record.GetTransactions()) {
               if (tx.GetTxId() == dropTxId) {
                   return true;
               }
           }
           return false;
       });

       // Send drop request — this will be blocked at planning stage.
       AsyncDropColumnTable(runtime, dropTxId, "/MyRoot", "TableWithTiering");

       // Wait until the plan is blocked (drop is in Propose state).
       runtime.WaitFor("blocked plan", [&] { return !blockedPlan.empty(); });

       // Try to move the table while drop is in progress.
       // The move should fail because the table is under operation (being dropped),
       auto* moveRequest = MoveTableRequest(++txId, "/MyRoot/TableWithTiering", "/MyRoot/MovedTable");
       AsyncSend(runtime, TTestTxConfig::SchemeShard, moveRequest);
       TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);

       // Unblock the blocked plan events so the drop can complete.
       blockedPlan.Unblock();
   }

}
