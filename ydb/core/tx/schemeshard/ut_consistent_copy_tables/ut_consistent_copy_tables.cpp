#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <ydb/core/base/table_index.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/local_indexes.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/tx/mediator/mediator_impl.h>
#include <ydb/core/tx/time_cast/time_cast.h>
#include <ydb/core/protos/schemeshard_config.pb.h>

using namespace NSchemeShardUT_Private;
using namespace NKikimr;
using NKikimrSchemeOp::EIndexType;

Y_UNIT_TEST_SUITE(TSchemeShardConsistentCopyTablesTest) {
    void SetupLogging(TTestActorRuntimeBase& runtime) {
        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
    }

    void ConsistentCopyTableWithIndex(
        const TString& indexDescription,
        NKikimrSchemeOp::EIndexType expectedIndexType,
        const TVector<TString>& indexKeyColumns)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
                Name: "TableWithIndex"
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

        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/TableWithIndex"
                DstPath: "/MyRoot/TableCopy"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableCopy"),
                          {NLs::PathExist, NLs::IsTable, NLs::IndexesCount(1)});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TableCopy/index", true, true),
                          {NLs::PathExist,
                           NLs::IndexType(expectedIndexType),
                           NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
                           NLs::IndexKeys(indexKeyColumns)});

        for (const auto& implTable : NTableIndex::GetImplTables(expectedIndexType, indexKeyColumns)) {
            TestDescribeResult(
                DescribePrivatePath(runtime,
                    TString::Join("/MyRoot/TableCopy/index/", implTable), true, true),
                {NLs::PathExist, NLs::IsTable});
        }
    }

    Y_UNIT_TEST(ConsistentCopyTableWithGlobalSyncIndex) {
        ConsistentCopyTableWithIndex(R"(
            IndexDescription {
                Name: "index"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobal
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobal,
        {"value"});
    }

    Y_UNIT_TEST(ConsistentCopyTableWithGlobalAsyncIndex) {
        ConsistentCopyTableWithIndex(R"(
            IndexDescription {
                Name: "index"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobalAsync
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobalAsync,
        {"value"});
    }

    Y_UNIT_TEST(ConsistentCopyTableWithGlobalUniqueIndex) {
        ConsistentCopyTableWithIndex(R"(
            IndexDescription {
                Name: "index"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobalUnique
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobalUnique,
        {"value"});
    }

    Y_UNIT_TEST(ConsistentCopyTableWithGlobalVectorKmeansTreeIndex) {
        ConsistentCopyTableWithIndex(R"(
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

    Y_UNIT_TEST(ConsistentCopyTableWithGlobalVectorKmeansTreePrefixIndex) {
        ConsistentCopyTableWithIndex(R"(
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

    Y_UNIT_TEST(ConsistentCopyTableWithGlobalFulltextPlainIndex) {
        ConsistentCopyTableWithIndex(R"(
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

    Y_UNIT_TEST(ConsistentCopyTableWithGlobalJsonIndex) {
        ConsistentCopyTableWithIndex(R"(
            IndexDescription {
                Name: "index"
                KeyColumnNames: ["json"]
                Type: EIndexTypeGlobalJson
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobalJson,
        {"json"});
    }

    Y_UNIT_TEST(ConsistentCopyTableWithGlobalJsonRowIdAutoProvisionIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        SetupLogging(runtime);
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

        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/texts"
                DstPath: "/MyRoot/texts_copy"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // The copy must have 2 indexes: json_idx and the auto-provisioned unique index.
        TestDescribeResult(DescribePath(runtime, "/MyRoot/texts_copy"), {
            NLs::PathExist, NLs::IsTable, NLs::IndexesCount(2),
        });

        // json_idx must preserve UseRowIdAsDocId=true through the copy.
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/texts_copy/json_idx"), {
            NLs::PathExist,
            NLs::IndexType(ff.GetEnableCompactFulltextIndex()
                ? NKikimrSchemeOp::EIndexTypeGlobalJsonCompact
                : NKikimrSchemeOp::EIndexTypeGlobalJson),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
        {
            const auto d = DescribePrivatePath(runtime, "/MyRoot/texts_copy/json_idx");
            const auto& ti = d.GetPathDescription().GetTableIndex();
            UNIT_ASSERT_C(ti.HasFulltextIndexDescription(),
                "json_idx copy: FulltextIndexDescription must be set");
            UNIT_ASSERT_C(ti.GetFulltextIndexDescription().GetUseRowIdAsDocId(),
                "json_idx copy: UseRowIdAsDocId must be preserved through ConsistentCopyTables");
        }

        {
            const auto d = DescribePrivatePath(runtime, "/MyRoot/texts_copy/json_idx/" + TString(NTableIndex::ImplTable));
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

        // Auto-provisioned unique index must have been copied.
        TestDescribeResult(DescribePrivatePath(runtime,
                TStringBuilder() << "/MyRoot/texts_copy/" << NTableIndex::NFulltext::RowIdUniqueIndexName), {
            NLs::PathExist,
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalUnique),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
    }

    // Compact fulltext indexes on a custom PK own three shared row-id objects on the main table: a
    // generated column, its sequence and one Ready unique index. ConsistentCopyTables must preserve that
    // infrastructure together with the physical compact index type and UseRowIdAsDocId metadata; otherwise
    // subsequent DML either cannot allocate doc ids or creates duplicate row-id infrastructure.
    void TestConsistentCopyTableWithCompactFulltextRowIdAutoProvision(bool relevance) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        SetupLogging(runtime);
        auto& ff = runtime.GetAppData().FeatureFlags;
        ff.SetEnableFulltextIndex(true);
        ff.SetEnableCompactFulltextIndex(true);
        ff.SetEnableFulltextIndexRowId(true);
        ff.SetEnableAddUniqueIndex(true);
        ff.SetEnableUniqConstraint(true);

        const auto expectedType = relevance
            ? NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance
            : NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact;
        const TString type = relevance
            ? "EIndexTypeGlobalFulltextCompactRelevance"
            : "EIndexTypeGlobalFulltextCompact";

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
                Name: "texts"
                Columns { Name: "pk"   Type: "Utf8" NotNull: true }
                Columns { Name: "text" Type: "String" }
                KeyColumnNames: ["pk"]
            }
            IndexDescription {
                Name: "fulltext_idx"
                KeyColumnNames: ["text"]
                Type: %s
                FulltextIndexDescription {
                    Settings {
                        columns: {
                            column: "text"
                            analyzers: {
                                tokenizer: STANDARD
                                use_filter_lowercase: true
                            }
                        }
                    }
                }
            }
        )", type.c_str()));
        env.TestWaitNotification(runtime, txId);

        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/texts"
                DstPath: "/MyRoot/texts_copy"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Exactly the compact fulltext index and the shared unique row-id index were copied.
        TestDescribeResult(DescribePath(runtime, "/MyRoot/texts_copy"), {
            NLs::PathExist, NLs::IsTable, NLs::IndexesCount(2),
        });

        // The generated Uint64 NOT NULL column still uses the copied table-local sequence.
        {
            const auto tableDesc = DescribePath(runtime, "/MyRoot/texts_copy");
            ui32 rowIdColumns = 0;
            for (const auto& column : tableDesc.GetPathDescription().GetTable().GetColumns()) {
                if (column.GetName() == NTableIndex::NFulltext::RowIdColumn) {
                    ++rowIdColumns;
                    UNIT_ASSERT_VALUES_EQUAL(column.GetType(), "Uint64");
                    UNIT_ASSERT(column.GetNotNull());
                    UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromSequence(),
                        NTableIndex::NFulltext::RowIdSequenceName);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(rowIdColumns, 1u,
                "consistent copy must contain exactly one auto-provisioned __ydb_row_id column");
        }
        TestDescribeResult(DescribePrivatePath(runtime,
                TStringBuilder() << "/MyRoot/texts_copy/" << NTableIndex::NFulltext::RowIdSequenceName), {
            NLs::PathExist,
        });

        TestDescribeResult(DescribePrivatePath(runtime,
                TStringBuilder() << "/MyRoot/texts_copy/" << NTableIndex::NFulltext::RowIdUniqueIndexName), {
            NLs::PathExist,
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalUnique),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
            NLs::IndexKeys({TString(NTableIndex::NFulltext::RowIdColumn)}),
        });

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/texts_copy/fulltext_idx"), {
            NLs::PathExist,
            NLs::IndexType(expectedType),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
            NLs::IndexKeys({"text"}),
        });
        {
            const auto indexDesc = DescribePrivatePath(runtime, "/MyRoot/texts_copy/fulltext_idx");
            const auto& index = indexDesc.GetPathDescription().GetTableIndex();
            UNIT_ASSERT_C(index.HasFulltextIndexDescription(),
                "copied compact fulltext index must preserve FulltextIndexDescription");
            UNIT_ASSERT_C(index.GetFulltextIndexDescription().GetUseRowIdAsDocId(),
                "copied compact fulltext index must preserve UseRowIdAsDocId=true");
        }

        const TVector<TString> indexKeys = {"text"};
        for (const auto& implTable : NTableIndex::GetImplTables(expectedType, indexKeys)) {
            TestDescribeResult(DescribePrivatePath(runtime,
                    TString::Join("/MyRoot/texts_copy/fulltext_idx/", implTable)), {
                NLs::PathExist, NLs::IsTable,
            });
        }
    }

    Y_UNIT_TEST(ConsistentCopyTableWithCompactFulltextPlainRowIdAutoProvision) {
        TestConsistentCopyTableWithCompactFulltextRowIdAutoProvision(/*relevance=*/false);
    }

    Y_UNIT_TEST(ConsistentCopyTableWithCompactFulltextRelevanceRowIdAutoProvision) {
        TestConsistentCopyTableWithCompactFulltextRowIdAutoProvision(/*relevance=*/true);
    }

    Y_UNIT_TEST(ConsistentCopyTableWithGlobalJsonRowIdManualInfraIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        SetupLogging(runtime);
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

        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/texts"
                DstPath: "/MyRoot/texts_copy"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // The copy must have 2 indexes: json_idx and the user-created unique index.
        TestDescribeResult(DescribePath(runtime, "/MyRoot/texts_copy"), {
            NLs::PathExist, NLs::IsTable, NLs::IndexesCount(2),
        });

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/texts_copy/json_idx"), {
            NLs::PathExist,
            NLs::IndexType(ff.GetEnableCompactFulltextIndex()
                ? NKikimrSchemeOp::EIndexTypeGlobalJsonCompact
                : NKikimrSchemeOp::EIndexTypeGlobalJson),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
        {
            const auto d = DescribePrivatePath(runtime, "/MyRoot/texts_copy/json_idx");
            const auto& ti = d.GetPathDescription().GetTableIndex();
            UNIT_ASSERT_C(ti.HasFulltextIndexDescription(),
                "json_idx copy: FulltextIndexDescription must be set");
            UNIT_ASSERT_C(ti.GetFulltextIndexDescription().GetUseRowIdAsDocId(),
                "json_idx copy: UseRowIdAsDocId must be preserved through ConsistentCopyTables");
        }

        {
            const auto d = DescribePrivatePath(runtime, "/MyRoot/texts_copy/json_idx/" + TString(NTableIndex::ImplTable));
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

        // User-created unique index must have been copied.
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/texts_copy/uniq_rowid"), {
            NLs::PathExist,
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalUnique),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });

        // Auto-provision index must NOT exist (user infra was reused).
        TestDescribeResult(DescribePrivatePath(runtime,
                TStringBuilder() << "/MyRoot/texts_copy/" << NTableIndex::NFulltext::RowIdUniqueIndexName), {
            NLs::PathNotExist,
        });
    }

    Y_UNIT_TEST(ConsistentCopyTableWithGlobalFulltextRelevanceIndex) {
        ConsistentCopyTableWithIndex(R"(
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

    Y_UNIT_TEST(ConsistentCopyWithOmitIndexesTrueSkipsIndexes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        SetupLogging(runtime);

        // 1. Create table with global sync index
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithIndex"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // 2. Copy with OmitIndexes=true (explicit user request)
        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/TableWithIndex"
                DstPath: "/MyRoot/TableCopy"
                OmitIndexes: true
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // 3. Verify main table exists
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TableCopy"),
                          {NLs::PathExist});

        // 4. Verify index does NOT exist (user requested to omit it)
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TableCopy/ValueIndex"),
                          {NLs::PathNotExist});
    }

    // Priority 1 Test 3: Incremental backup path should still work
    // (Ensure fix didn't break the use case it was designed for)
    Y_UNIT_TEST(IncrementalBackupIndexesContinuesToWork) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        // Prepare backup directories
        TestMkDir(runtime, ++txId, "/MyRoot", ".backups");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot/.backups", "collections");
        env.TestWaitNotification(runtime, txId);

        // Create incremental backup collection
        TString collectionSettings = R"(
            Name: "TestCollection"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableWithIndex"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        // Create table with one global sync index
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithIndex"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Execute full backup
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/TestCollection")");
        env.TestWaitNotification(runtime, txId);

        // Verify CDC stream exists on main table
        auto mainTableDesc = DescribePrivatePath(runtime, "/MyRoot/TableWithIndex", true, true);
        UNIT_ASSERT(mainTableDesc.GetPathDescription().HasTable());

        const auto& tableDesc = mainTableDesc.GetPathDescription().GetTable();
        bool foundMainTableCdc = false;

        for (size_t i = 0; i < tableDesc.CdcStreamsSize(); ++i) {
            const auto& cdcStream = tableDesc.GetCdcStreams(i);
            if (cdcStream.GetName().EndsWith("_continuousBackupImpl")) {
                foundMainTableCdc = true;
                break;
            }
        }
        UNIT_ASSERT_C(foundMainTableCdc, "Main table should have CDC stream for incremental backup");

        // Verify CDC stream exists on index implementation table
        auto indexDesc = DescribePrivatePath(runtime, "/MyRoot/TableWithIndex/ValueIndex", true, true);
        UNIT_ASSERT(indexDesc.GetPathDescription().HasTableIndex());

        // Get index implementation table
        UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetPathDescription().ChildrenSize(), 1);
        TString indexImplTableName = indexDesc.GetPathDescription().GetChildren(0).GetName();

        auto indexImplTableDesc = DescribePrivatePath(runtime,
            "/MyRoot/TableWithIndex/ValueIndex/" + indexImplTableName, true, true);
        UNIT_ASSERT(indexImplTableDesc.GetPathDescription().HasTable());

        const auto& indexTableDesc = indexImplTableDesc.GetPathDescription().GetTable();
        bool foundIndexCdc = false;

        for (size_t i = 0; i < indexTableDesc.CdcStreamsSize(); ++i) {
            const auto& cdcStream = indexTableDesc.GetCdcStreams(i);
            if (cdcStream.GetName().EndsWith("_continuousBackupImpl")) {
                foundIndexCdc = true;
                break;
            }
        }
        UNIT_ASSERT_C(foundIndexCdc,
                     "Index impl table should have CDC stream for incremental backup");
    }

    Y_UNIT_TEST(BackupPipePrewarmTargetsOnlyNewBackupShards) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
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
            Name: "Source"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 3
        )");
        env.TestWaitNotification(runtime, txId);

        auto copy = [&](const char* name, bool isBackup, bool expectHints) {
            THashSet<ui64> hinted;
            auto observer = runtime.AddObserver<TEvMediatorTimecast::TEvWatch>([&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                if (record.PrewarmTabletIdsSize()) {
                    UNIT_ASSERT_VALUES_EQUAL(record.BucketSize(), 0);
                    for (ui64 tablet : record.GetPrewarmTabletIds()) {
                        hinted.insert(tablet);
                    }
                }
            });
            TestConsistentCopyTables(runtime, ++txId, "/MyRoot/Tenant", Sprintf(R"(
                CopyTableDescriptions {
                    SrcPath: "/MyRoot/Tenant/Source"
                    DstPath: "/MyRoot/Tenant/%s"
                    IsBackup: %s
                }
            )", name, isBackup ? "true" : "false"));
            env.TestWaitNotification(runtime, txId);
            if (!expectHints) {
                UNIT_ASSERT(hinted.empty());
                return;
            }
            const auto dst = DescribePath(runtime, Sprintf("/MyRoot/Tenant/%s", name), true, true);
            UNIT_ASSERT_VALUES_EQUAL(hinted.size(), 3u);
            for (const auto& partition : dst.GetPathDescription().GetTablePartitions()) {
                UNIT_ASSERT(hinted.erase(partition.GetDatashardId()));
            }
            UNIT_ASSERT(hinted.empty());
        };

        copy("Disabled", true, false);
        runtime.GetAppData().SchemeShardConfig.SetEnableBackupPipePrewarm(true);
        copy("Regular", false, false);
        copy("Backup", true, true);
    }

    Y_UNIT_TEST(PacedBackupCopyKeepsSnapshotBeforeDistributedWrite) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        // The root domain in TTestEnv uses a fake coordinator without a
        // mediator. A tenant gives us the real plan and timecast machinery.
        TestCreateSubDomain(runtime, 100, "/MyRoot", R"(Name: "Tenant")");
        TestAlterSubDomain(runtime, 101, "/MyRoot", R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 1
        )");
        env.TestWaitNotification(runtime, 101);
        const auto tenant = DescribePath(runtime, "/MyRoot/Tenant");
        const auto& params = tenant.GetPathDescription().GetDomainDescription().GetProcessingParams();
        UNIT_ASSERT_VALUES_EQUAL(params.CoordinatorsSize(), 1);
        const auto coordinator = params.GetCoordinators(0);

        TActorId bucket;
        ui64 registered = 0;
        auto observeBucket = runtime.AddObserver<TEvTxMediator::TEvStepPlanComplete>([&](const auto& ev) {
            bucket = ev->GetRecipientRewrite();
            registered = ev->Get()->Step;
        });
        TestCreateTable(runtime, 102, "/MyRoot/Tenant", R"(
            Name: "Source"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
        )");
        env.TestWaitNotification(runtime, 102);
        UNIT_ASSERT(bucket);
        runtime.EnableScheduleForActor(bucket);
        const TString source = "/MyRoot/Tenant/Source";
        WriteRow(runtime, 201, source, 0, 1, "before-a");
        WriteRow(runtime, 202, source, 1, 3000000000u, "before-b");

        // Check the visible rows through DataShard's MVCC read path. Private
        // backup tables only support batch scans with the backup read hint.
        auto checkRows = [&](const TString& path, bool backup, TStringBuf first, TStringBuf second) {
            const auto description = DescribePath(runtime, path, true, true);
            TestDescribeResult(description, {NLs::IsBackupTable(backup)});
            const auto& table = description.GetPathDescription();
            UNIT_ASSERT_VALUES_EQUAL(table.TablePartitionsSize(), 2);
            for (int i = 0; i < 2; ++i) {
                const auto sender = runtime.AllocateEdgeActor();
                auto request = std::make_unique<TEvDataShard::TEvRead>();
                auto& record = request->Record;
                record.SetReadId(1);
                record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);
                record.MutableTableId()->SetOwnerId(table.GetSelf().GetSchemeshardId());
                record.MutableTableId()->SetTableId(table.GetSelf().GetPathId());
                record.AddColumns(1);
                record.AddColumns(2);
                if (backup) {
                    record.SetHints(NKikimrTxDataShard::TEvRead::HINT_BATCH |
                        NKikimrTxDataShard::TEvRead::HINT_READ_BACKUP_COPY);
                }
                const auto unbounded = TSerializedCellVec::Serialize({});
                request->Ranges.emplace_back(unbounded, unbounded, true, true);
                ForwardToTablet(runtime, table.GetTablePartitions(i).GetDatashardId(), sender, request.release());

                auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(sender);
                const auto& result = *response->Get();
                UNIT_ASSERT_VALUES_EQUAL_C(result.Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS,
                    path << " partition " << i << " " << result.Record.ShortDebugString());
                UNIT_ASSERT(result.Record.GetFinished());
                UNIT_ASSERT_VALUES_EQUAL(result.GetRowsCount(), 1u);
                const auto cells = result.GetCells(0);
                UNIT_ASSERT_VALUES_EQUAL(cells.size(), 2u);
                UNIT_ASSERT_VALUES_EQUAL(cells[0].AsValue<ui32>(), i == 0 ? 1u : 3000000000u);
                UNIT_ASSERT_VALUES_EQUAL(cells[1].AsBuf(), i == 0 ? first : second);
            }
        };
        checkRows(source, false, "before-a", "before-b");

        constexpr ui64 copyId = 103;
        constexpr ui64 writeId = 203;
        ui64 copyStep = 0, writeStep = 0;
        auto observeCoordinator = runtime.AddObserver<TEvTxCoordinator::TEvCoordinatorStep>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            for (const auto& tx : record.GetTransactions()) {
                if (tx.GetTxId() == copyId) {
                    UNIT_ASSERT(tx.GetPacedCopy());
                    copyStep = record.GetStep();
                } else if (tx.GetTxId() == writeId) {
                    writeStep = record.GetStep();
                }
            }
        });
        TBlockEvents<TEvents::TEvWakeup> ticks(runtime,
            [&](const auto& ev){ return ev->GetRecipientRewrite() == bucket; });
        TBlockEvents<TEvTxProcessing::TEvPlanStep> delivery(runtime, [](const auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransactions()) {
                if (tx.GetTxId() == copyId || tx.GetTxId() == writeId) {
                    return true;
                }
            }
            return false;
        });
        runtime.GetAppData().SchemeShardConfig.SetEnablePacedCopyPlan(true);
        TestCreateTable(runtime, copyId, "/MyRoot/Tenant", R"(
            Name: "Copy"
            CopyFromTable: "/MyRoot/Tenant/Source"
            IsBackup: true
        )");
        runtime.WaitFor("deferred copy", [&]{ return copyStep && !ticks.empty(); });
        UNIT_ASSERT(delivery.empty());

        // Plan one later transaction on both source shards while the earlier
        // copy is registered in the bucket but has not reached either shard.
        TFakeDataReq write(runtime, writeId, source, R"(
            (
                (let a '( '('key (Uint32 '1)) ))
                (let b '( '('key (Uint32 '3000000000)) ))
                (let upd '( '('value (Utf8 'after)) ))
                (return (AsList
                    (UpdateRow '/MyRoot/Tenant/Source a upd)
                    (UpdateRow '/MyRoot/Tenant/Source b upd)
                ))
            )
        )");
        bool activeZone = false;
        UNIT_ASSERT(write.Propose(false, activeZone) == NMiniKQL::IEngineFlat::EStatus::Unknown);
        write.Plan(coordinator);
        runtime.WaitFor("later write registered", [&]{ return writeStep && registered >= writeStep; });
        UNIT_ASSERT(writeStep > copyStep);
        UNIT_ASSERT(delivery.empty());
        delivery.Stop();
        ticks.Stop().Unblock();

        TSet<ui64> committed;
        for (size_t i = 0; i < 2; ++i) {
            TAutoPtr<IEventHandle> handle;
            auto* result = runtime.GrabEdgeEventIf<TEvDataShard::TEvProposeTransactionResult>(handle,
                [](const auto& msg){ return msg.GetTxId() == writeId; });
            UNIT_ASSERT(result && result->IsComplete());
            UNIT_ASSERT(committed.insert(result->GetOrigin()).second);
        }
        env.TestWaitNotification(runtime, copyId);
        checkRows(source, false, "after", "after");
        checkRows("/MyRoot/Tenant/Copy", true, "before-a", "before-b");
    }

    Y_UNIT_TEST(PacedCopyPlanRequiresOptInAndBackupTargets) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        for (const char* name : {"A", "B"}) {
            TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "%s"
                Columns { Name: "key" Type: "Uint32" }
                KeyColumnNames: ["key"]
            )", name));
            env.TestWaitNotification(runtime, txId);
        }

        auto copy = [&](const char* suffix, bool backupB, bool expectPacing) {
            bool observed = false;
            auto observer = runtime.AddObserver<TEvTxProxy::TEvProposeTransaction>([&](const auto& ev) {
                const auto& proposal = ev->Get()->Record.GetTransaction();
                if (proposal.GetTxId() == txId) {
                    observed = true;
                    // Both source-destination pairs and SchemeShard still
                    // participate in the same durable transaction.
                    UNIT_ASSERT_VALUES_EQUAL(proposal.AffectedSetSize(), 5);
                    UNIT_ASSERT_VALUES_EQUAL(proposal.GetFlags(), expectPacing
                        ? TEvTxProxy::TEvProposeTransaction::FlagPacedCopy : 0u);
                }
            });
            TestConsistentCopyTables(runtime, ++txId, "/MyRoot", Sprintf(R"(
                CopyTableDescriptions {
                    SrcPath: "/MyRoot/A"
                    DstPath: "/MyRoot/A%s"
                    IsBackup: true
                }
                CopyTableDescriptions {
                    SrcPath: "/MyRoot/B"
                    DstPath: "/MyRoot/B%s"
                    IsBackup: %s
                }
            )", suffix, suffix, backupB ? "true" : "false"));
            env.TestWaitNotification(runtime, txId);
            UNIT_ASSERT(observed);
        };

        copy("Default", true, false);
        runtime.GetAppData().SchemeShardConfig.SetEnablePacedCopyPlan(true);
        copy("Mixed", false, false);
        copy("Backup", true, true);
    }

    // Priority 2 Test 1: Multiple indexes
    Y_UNIT_TEST(ConsistentCopyTableWithMultipleIndexes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        SetupLogging(runtime);

        // 1. Create table with multiple global indexes
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithMultipleIndexes"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value1" Type: "Utf8" }
                Columns { Name: "value2" Type: "Utf8" }
                Columns { Name: "value3" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex1"
                KeyColumnNames: ["value1"]
                Type: EIndexTypeGlobal
            }
            IndexDescription {
                Name: "ValueIndex2"
                KeyColumnNames: ["value2"]
                Type: EIndexTypeGlobalAsync
            }
            IndexDescription {
                Name: "ValueIndex3"
                KeyColumnNames: ["value3"]
                Type: EIndexTypeGlobalUnique
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // 2. Perform consistent copy
        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/TableWithMultipleIndexes"
                DstPath: "/MyRoot/TableCopy"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // 3. Verify both indexes and their impl tables exist
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TableCopy"),
                          {NLs::PathExist});

        // Check indexes
        NKikimrSchemeOp::EIndexType expectedType[3] = {EIndexType::EIndexTypeGlobal,
            EIndexType::EIndexTypeGlobalAsync, EIndexType::EIndexTypeGlobalUnique};
        size_t i = 0;
        for (auto idx: {"ValueIndex1", "ValueIndex2", "ValueIndex3"}) {
            auto indexDesc = DescribePrivatePath(runtime, TString::Join("/MyRoot/TableCopy/", idx), true, true);
            UNIT_ASSERT(indexDesc.GetPathDescription().HasTableIndex());
            auto tableIndex = indexDesc.GetPathDescription().GetTableIndex();
            UNIT_ASSERT_VALUES_EQUAL(tableIndex.GetState(), NKikimrSchemeOp::EIndexStateReady);
            UNIT_ASSERT_VALUES_EQUAL(tableIndex.GetType(), expectedType[i]);
            UNIT_ASSERT_VALUES_EQUAL(tableIndex.KeyColumnNamesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(tableIndex.GetKeyColumnNames(0), Sprintf("value%d", i+1));
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetPathDescription().ChildrenSize(), 1);
            TestDescribeResult(DescribePrivatePath(runtime,
                TString::Join("/MyRoot/TableCopy/", idx, "/", NTableIndex::ImplTable)),
                {NLs::PathExist});
            i++;
        }
    }

    // After a real vector index build, the transient 'indexImplPostingTable<N>build' intermediates are dropped
    // but their entries linger in the parent index's Children map.
    // CreateConsistentCopyTables should not fail on these stale references.
    Y_UNIT_TEST(ConsistentCopyTableAfterVectorIndexBuild) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"       Type: "Uint32" }
            Columns { Name: "embedding" Type: "String" }
            Columns { Name: "prefix"    Type: "Uint32" }
            Columns { Name: "value"     Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        WriteVectorTableRows(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/Table", 0, 0, 200);

        const ui64 buildIndexTx = ++txId;
        TestBuildVectorIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard,
            "/MyRoot", "/MyRoot/Table", "index1", {"embedding"});
        env.TestWaitNotification(runtime, buildIndexTx);

        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table"
                DstPath: "/MyRoot/TableCopy"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableCopy"),
            {NLs::PathExist, NLs::IsTable, NLs::IndexesCount(1)});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TableCopy/index1", true, true), {
            NLs::PathExist,
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree),
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
        });
    }

    // Priority 1 Test 3: Consistent copy of column table with local bloom indexes
    Y_UNIT_TEST(ConsistentCopyColumnTableWithLocalBloomIndexes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        SetupLogging(runtime);

        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);

        // 1. Create column table with local bloom indexes
        TestCreateColumnTable(runtime, ++txId, "/MyRoot",
            NLocalIndexes::OlapTableWithBloomAndNgramIndexes("ColumnTableWithLocalIndexes"));
        env.TestWaitNotification(runtime, txId);

        // 2. Perform consistent copy with backup flag (required for column tables)
        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/ColumnTableWithLocalIndexes"
                DstPath: "/MyRoot/ColumnTableWithLocalIndexesCopy"
                IsBackup: true
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // 3. Verify the copied table and both bloom indexes are ready scheme objects
        NLocalIndexes::CheckOlapTableWithBloomAndNgramIndexesReady(runtime, "/MyRoot/ColumnTableWithLocalIndexesCopy");
    }

    Y_UNIT_TEST(ConsistentCopyRowTableWithMultipleBloomPrefixes) {
        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);

            {
                TInactiveZone inactive(activeZone);
                // Create source table with multiple bloom filter prefixes
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "src"
                    Columns { Name: "Key1" Type: "Uint64"}
                    Columns { Name: "Key2" Type: "Uint64"}
                    Columns { Name: "Value" Type: "Utf8"}
                    KeyColumnNames: ["Key1", "Key2"]
                    PartitionConfig {
                        ByKeyFilterPrefixes { PrefixLength: 1 }
                        ByKeyFilterPrefixes { PrefixLength: 2 }
                    }
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                // Restart SchemeShard to trigger migration to scheme objects
                TActorId sender = runtime.AllocateEdgeActor();
                GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);
                runtime.SimulateSleep(TDuration::Seconds(5));

                // Verify source has bloom filters after migration
                NLocalIndexes::CheckRowTableBloomSchemeObjects(runtime, "/MyRoot/src",
                    {1, 2},
                    {{"idx_bloom_1", {"Key1"}}, {"idx_bloom_2", {"Key1", "Key2"}}});
            }

            // Perform consistent copy operation with reboots
            {
                TInactiveZone inactive(activeZone);
                TestConsistentCopyTables(runtime, ++t.TxId, "/", R"(
                    CopyTableDescriptions {
                      SrcPath: "/MyRoot/src"
                      DstPath: "/MyRoot/dst"
                    })");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                // Verify copy has all bloom filters
                NLocalIndexes::CheckRowTableBloomSchemeObjects(runtime, "/MyRoot/dst",
                    {1, 2},
                    {{"idx_bloom_1", {"Key1"}}, {"idx_bloom_2", {"Key1", "Key2"}}});
            }
        });
    }

    Y_UNIT_TEST(IsBackupDuringBuildIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        SetupLogging(runtime);

        // Create table
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table1"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> indexBlocker(runtime, [&](const auto& ev) {
            const auto& rec = ev->Get()->Record;
            return rec.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpApplyIndexBuild;
        });

        const ui64 buildIndexTx = ++txId;
        AsyncBuildIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table1",
            TBuildIndexConfig{"index1", NKikimrSchemeOp::EIndexTypeGlobal, {"value"}, {}, {}});
        runtime.WaitFor("Index finalize request", [&]{ return indexBlocker.size(); });

        // Perform consistent copy like in export/s3, but don't let it complete
        TBlockEvents<TEvDataShard::TEvProposeTransaction> copyBlocker(runtime, [&](const auto& ev) {
            const auto& rec = ev->Get()->Record;
            if (rec.GetTxKind() == NKikimrTxDataShard::TX_KIND_SCHEME) {
                NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
                bool ok = schemeTx.ParseFromArray(rec.GetTxBody().data(), rec.GetTxBody().size());
                if (ok) {
                    return schemeTx.HasReceiveSnapshot();
                }
            }
            return false;
        });
        const ui64 copyTx = ++txId;
        AsyncConsistentCopyTables(runtime, copyTx, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table1"
                DstPath: "/MyRoot/TableBackup"
                OmitIndexes: true
                IsBackup: true
            }
        )");
        runtime.WaitFor("Copy snapshot request", [&]{ return copyBlocker.size(); });

        // Wait for failed ApplyIndexBuild response (another scheme transaction is in progress)
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> applyResponseBlocker(runtime, [&](const auto& ev) {
            const auto& rec = ev->Get()->Record;
            return rec.GetStatus() == NKikimrScheme::StatusMultipleModifications;
        });
        indexBlocker.Stop().Unblock();
        runtime.WaitFor("Failed apply response", [&]{ return applyResponseBlocker.size(); });
        applyResponseBlocker.Stop().Unblock();

        // Let copying finish
        copyBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, copyTx);

        // Wait for finished index build (it shouldn't fail)
        env.TestWaitNotification(runtime, buildIndexTx);
        auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        // Check that the table is not locked by dropping it
        TestDropTable(runtime, ++txId, "/MyRoot", "Table1");
    }

    Y_UNIT_TEST(SkipUnfinishedIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        SetupLogging(runtime);

        // Create table
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table1"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> indexBlocker(runtime, [&](const auto& ev) {
            const auto& rec = ev->Get()->Record;
            return rec.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpApplyIndexBuild;
        });

        const ui64 buildIndexTx = ++txId;
        AsyncBuildIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table1",
            TBuildIndexConfig{"index1", NKikimrSchemeOp::EIndexTypeGlobal, {"value"}, {}, {}});
        runtime.WaitFor("Index finalize request", [&]{ return indexBlocker.size(); });

        // Perform consistent copy with indexes - it should skip the unfinished index
        const ui64 copyTx = ++txId;
        AsyncConsistentCopyTables(runtime, copyTx, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table1"
                DstPath: "/MyRoot/TableBackup"
                IsBackup: true
            }
        )");
        env.TestWaitNotification(runtime, copyTx);

        // Let index build finish (it shouldn't fail!)
        indexBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, buildIndexTx);

        auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        // Check that the unfinished index is not copied
        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableBackup/index1"), {NLs::PathNotExist});

        // Check that the table is not left locked by dropping it
        TestDropTable(runtime, ++txId, "/MyRoot", "Table1");
    }

    Y_UNIT_TEST(ConsistentCopyTableWithMultiColumnStatistics) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "src"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            MultiColumnStatistics { Name: "s1" ColumnNames: "value" Types: COUNT_MIN_SKETCH }
        )");
        env.TestWaitNotification(runtime, txId);

        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/src"
                DstPath: "/MyRoot/dst"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/src", true, true), {
            NLs::PathExist,
            NLs::CheckMultiColumnStatistics("s1", {"value"}, {NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH}),
        });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/dst", true, true), {
            NLs::PathExist,
            NLs::CheckMultiColumnStatistics("s1", {"value"}, {NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH}),
        });
    }

    Y_UNIT_TEST(ConsistentCopyColumnTableWithMultiColumnStatistics) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "src"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "key" Type: "Uint32" NotNull: true }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: "key"
            }
            MultiColumnStatistics { Name: "s1" ColumnNames: "value" Types: COUNT_MIN_SKETCH }
        )");
        env.TestWaitNotification(runtime, txId);

        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/src"
                DstPath: "/MyRoot/dst"
                IsBackup: true
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/dst", true, true), {
            NLs::PathExist,
            NLs::CheckColumnTableMultiColumnStatistics("s1", {"value"}, {NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH}),
        });
    }

    Y_UNIT_TEST(ConsistentCopyTableWithDefaultFromExpressionColumns) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        SetupLogging(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDefaultFromExpression(true);
        runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(true);
        runtime.GetAppData().FeatureFlags.SetEnableGeneratedVirtual(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a"   Type: "Int32"  }
            Columns { Name: "b"   Type: "Int32"  }
            Columns {
                Name: "default_value"
                Type: "Uint64"
                DefaultFromExpression {
                    ExprText: "42u"
                    Stored: true Writable: true
                }
            }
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

        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table"
                DstPath: "/MyRoot/TableCopy"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto findColumn = [](const NKikimrScheme::TEvDescribeSchemeResult& describe,
                             const TString& name) -> const NKikimrSchemeOp::TColumnDescription* {
            for (const auto& column : describe.GetPathDescription().GetTable().GetColumns()) {
                if (column.GetName() == name) {
                    return &column;
                }
            }
            return nullptr;
        };

        auto describe = DescribePath(runtime, "/MyRoot/TableCopy");

        const auto* defaultValue = findColumn(describe, "default_value");
        UNIT_ASSERT_C(defaultValue && defaultValue->HasDefaultFromExpression(), describe.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(defaultValue->GetDefaultFromExpression().GetExprText(), "42u");
        UNIT_ASSERT(defaultValue->GetDefaultFromExpression().GetStored());
        UNIT_ASSERT(defaultValue->GetDefaultFromExpression().GetWritable());
        UNIT_ASSERT_VALUES_EQUAL(defaultValue->GetDefaultFromExpression().DependencyColumnNamesSize(), 0u);

        const auto* sum = findColumn(describe, "sum");
        UNIT_ASSERT_C(sum && sum->HasDefaultFromExpression(), describe.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(sum->GetDefaultFromExpression().GetExprText(), "a + b");
        UNIT_ASSERT_VALUES_EQUAL(sum->GetDefaultFromExpression().GetStored(), true);
        UNIT_ASSERT_VALUES_EQUAL(sum->GetDefaultFromExpression().DependencyColumnNamesSize(), 2u);

        const auto* diff = findColumn(describe, "diff");
        UNIT_ASSERT_C(diff && diff->HasDefaultFromExpression(), describe.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(diff->GetDefaultFromExpression().GetExprText(), "a - b");
        UNIT_ASSERT(!diff->GetDefaultFromExpression().GetStored());
    }

    Y_UNIT_TEST(CannotCopyBackupTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // Create a regular source table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Create a backup table from it
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BackupTable"
            CopyFromTable: "/MyRoot/Table"
            IsBackup: true
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BackupTable", true), {
            NLs::IsBackupTable(true),
        });

        // Cannot copy a backup table (single CopyTable)
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "CopyOfBackup"
            CopyFromTable: "/MyRoot/BackupTable"
        )", {NKikimrScheme::StatusSchemeError});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/CopyOfBackup"), {NLs::PathNotExist});

        // Cannot copy a backup table (ConsistentCopyTables)
        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/BackupTable"
                DstPath: "/MyRoot/ConsistentCopyOfBackup"
            }
        )", {NKikimrScheme::StatusSchemeError});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/ConsistentCopyOfBackup"), {NLs::PathNotExist});

        // Cannot copy a backup table even as part of a larger consistent operation
        TestConsistentCopyTables(runtime, ++txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table"
                DstPath: "/MyRoot/CopyOfTable"
            }
            CopyTableDescriptions {
                SrcPath: "/MyRoot/BackupTable"
                DstPath: "/MyRoot/CopyOfBackupTable"
            }
        )", {NKikimrScheme::StatusSchemeError});
        // The whole operation must be rejected before any part is proposed:
        // no destination paths may exist
        TestDescribeResult(DescribePath(runtime, "/MyRoot/CopyOfTable"), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/CopyOfBackupTable"), {NLs::PathNotExist});
    }
}
