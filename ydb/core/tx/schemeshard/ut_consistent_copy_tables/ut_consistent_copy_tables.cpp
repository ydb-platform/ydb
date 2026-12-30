#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <ydb/core/base/table_index.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tablet_helpers/runtime.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/local_indexes.h>
#include <ydb/core/tx/tx.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>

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

    Y_UNIT_TEST(BackupCopyWindowAndReplyBatchesAfterReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& config = runtime.GetAppData().SchemeShardConfig;
        config.SetMaxBackupCopyProposalsInFlight(1);
        config.SetBackupPreparedBatchSize(16);
        config.SetBackupSchemaChangedBatchSize(16);

        ui64 txId = 100;
        for (const char* name : {"A", "B"}) {
            TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "%s"
                Columns { Name: "key" Type: "Uint32" }
                KeyColumnNames: ["key"]
                UniformPartitionsCount: 3
            )", name));
            env.TestWaitNotification(runtime, txId);
        }

        const ui64 copyId = ++txId;
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plans(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetTransaction().GetTxId() == copyId;
        });
        TBlockEvents<TEvDataShard::TEvProposeTransactionResult> prepared(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetTxId() == copyId && ev->Get()->IsPrepared();
        });
        TestConsistentCopyTables(runtime, copyId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/A"
                DstPath: "/MyRoot/CopyA"
                IsBackup: true
            }
            CopyTableDescriptions {
                SrcPath: "/MyRoot/B"
                DstPath: "/MyRoot/CopyB"
                IsBackup: true
            }
        )");

        // One slot per suboperation, both parts share the same transaction id.
        auto initialWindow = [&] {
            runtime.WaitFor("two independent copy windows", [&]{ return prepared.size() >= 2; });
            env.SimulateSleep(runtime, TDuration::MilliSeconds(20));
            UNIT_ASSERT_VALUES_EQUAL(prepared.size(), 2u);
            TSet<ui64> origins;
            for (const auto& ev : prepared) {
                UNIT_ASSERT(origins.insert(ev->Get()->Record.GetOrigin()).second);
            }
            return origins;
        };
        const auto initial = initialWindow();
        TBlockEvents<NSchemeShard::TEvPrivate::TEvFlushBackupReplies> flush(runtime);
        prepared.Unblock();
        // Switching suboperations drains the first reply. Hold the tail of
        // the second one and lose it on restart, together with both cursors.
        runtime.WaitFor("one window advanced, one flush held", [&] {
            return !flush.empty() && !prepared.empty();
        });
        UNIT_ASSERT_VALUES_EQUAL(prepared.size(), 1u);
        UNIT_ASSERT(!initial.contains(prepared.front()->Get()->Record.GetOrigin()));
        UNIT_ASSERT(plans.empty());
        prepared.clear();
        flush.Stop();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        UNIT_ASSERT(initialWindow() == initial);
        UNIT_ASSERT(plans.empty());

        TSet<ui64> participants;
        auto observe = runtime.AddObserver<TEvDataShard::TEvProposeTransactionResult>([&](const auto& ev) {
            if (ev->Get()->Record.GetTxId() == copyId && ev->Get()->IsPrepared()) {
                participants.insert(ev->Get()->Record.GetOrigin());
            }
        });
        prepared.Stop().Unblock();
        runtime.WaitFor("single joint copy proposal", [&]{ return !plans.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(participants.size(), 12u);
        UNIT_ASSERT(participants.insert(TTestTxConfig::SchemeShard).second);
        const auto& proposal = plans.front()->Get()->Record.GetTransaction();
        UNIT_ASSERT_VALUES_EQUAL(proposal.AffectedSetSize(), participants.size());
        for (const auto& item : proposal.GetAffectedSet()) {
            UNIT_ASSERT(participants.erase(item.GetTabletId()));
        }
        UNIT_ASSERT(participants.empty());
        observe.Remove();
        plans.Stop().Unblock();
        env.TestWaitNotification(runtime, copyId);
        for (const char* name : {"CopyA", "CopyB"}) {
            const auto result = DescribePath(runtime, Sprintf("/MyRoot/%s", name), true, true);
            TestDescribeResult(result, {NLs::PathExist, NLs::IsBackupTable(true)});
            UNIT_ASSERT_VALUES_EQUAL(result.GetPathDescription().TablePartitionsSize(), 3);
        }
    }

    void CheckCopyProposalWindow(ui32 limit, bool backup, bool reboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().SchemeShardConfig.SetMaxBackupCopyProposalsInFlight(limit);

        TestCreateTable(runtime, 100, "/MyRoot", R"(
            Name: "Source"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 4
        )");
        env.TestWaitNotification(runtime, 100);

        ui64 replayOrigin = 0;
        TBlockEvents<TEvDataShard::TEvProposeTransactionResult> prepared(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.GetTxId() == 101 && record.GetOrigin() != replayOrigin &&
                record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED;
        });
        TestCreateTable(runtime, 101, "/MyRoot", Sprintf(R"(
            Name: "Copy"
            CopyFromTable: "/MyRoot/Source"
            IsBackup: %s
        )", backup ? "true" : "false"));

        const size_t total = 8; // Four source and four destination shards.
        const size_t window = backup && limit ? limit : total;
        runtime.WaitFor("initial proposals", [&] { return prepared.size() >= window; });
        env.SimulateSleep(runtime, TDuration::MilliSeconds(20));
        UNIT_ASSERT_VALUES_EQUAL(prepared.size(), window);

        if (reboot) {
            prepared.clear();
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            runtime.WaitFor("recovered window", [&] { return prepared.size() >= window; });
            env.SimulateSleep(runtime, TDuration::MilliSeconds(20));
            UNIT_ASSERT_VALUES_EQUAL(prepared.size(), window);
        }

        THashSet<ui64> origins;
        for (size_t i = 0; i < total - window; ++i) {
            const auto& reply = prepared.front();
            const auto recipient = reply->GetRecipientRewrite();
            const auto sender = reply->Sender;
            const auto record = reply->Get()->Record;
            UNIT_ASSERT(origins.insert(record.GetOrigin()).second);
            prepared.Unblock(1);
            runtime.WaitFor("replacement proposal", [&] { return prepared.size() >= window; });
            if (i == 0) {
                // Duplicate PREPARED must not release a second slot.
                replayOrigin = record.GetOrigin();
                auto duplicate = MakeHolder<TEvDataShard::TEvProposeTransactionResult>();
                duplicate->Record.CopyFrom(record);
                runtime.Send(recipient, sender, duplicate.Release());
            }
            env.SimulateSleep(runtime, TDuration::MilliSeconds(10));
            UNIT_ASSERT_VALUES_EQUAL(prepared.size(), window);
        }
        for (const auto& ev : prepared) {
            UNIT_ASSERT(origins.insert(ev->Get()->Record.GetOrigin()).second);
        }
        UNIT_ASSERT_VALUES_EQUAL(origins.size(), total);
        prepared.Stop().Unblock();
        env.TestWaitNotification(runtime, 101);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Copy", true), {NLs::IsBackupTable(backup)});
    }

    Y_UNIT_TEST(BackupCopyProposalWindow) {
        CheckCopyProposalWindow(3, true, false);
    }

    Y_UNIT_TEST(BackupCopyProposalWindowReboot) {
        CheckCopyProposalWindow(1, true, true);
    }

    Y_UNIT_TEST(BackupCopyProposalWindowDisabled) {
        CheckCopyProposalWindow(0, true, false);
    }

    Y_UNIT_TEST(RegularCopyBypassesBackupCopyProposalWindow) {
        CheckCopyProposalWindow(2, false, false);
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

    void StartBackupCopy(TTestBasicRuntime& runtime, TTestEnv& env, ui64 txId) {
        TestCreateTable(runtime, txId - 1, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 4
        )");
        env.TestWaitNotification(runtime, txId - 1);
        TestCreateTable(runtime, txId, "/MyRoot", R"(
            Name: "BackupTable"
            CopyFromTable: "/MyRoot/Table"
            IsBackup: true
        )");
    }

    ui64 CompletedReplies(TTestBasicRuntime& runtime, const TString& txName) {
        return GetTabletTxCompleted(runtime, TTestTxConfig::SchemeShard, "SchemeShard/" + txName);
    }

    Y_UNIT_TEST(BackupPreparedBatchFullAndTail) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().SchemeShardConfig.SetBackupPreparedBatchSize(3);
        constexpr ui64 txId = 102;
        TBlockEvents<TEvDataShard::TEvProposeTransactionResult> prepared(runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.GetTxId() == txId &&
                record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED;
        });
        StartBackupCopy(runtime, env, txId);
        runtime.WaitFor("four source and four destination replies", [&] { return prepared.size() == 8; });

        const auto before = CompletedReplies(runtime, "TxDataShardProposeResult");
        TBlockEvents<NSchemeShard::TEvPrivate::TEvFlushBackupReplies> flush(runtime);
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plan(runtime);
        prepared.Stop().Unblock();
        runtime.WaitFor("pending partial batch", [&] { return !flush.empty(); });
        env.SimulateSleep(runtime, TDuration::MilliSeconds(20));
        UNIT_ASSERT_VALUES_EQUAL(CompletedReplies(runtime, "TxDataShardProposeResult") - before, 2u);
        UNIT_ASSERT(plan.empty());

        flush.Stop().Unblock();
        runtime.WaitFor("all participants prepared", [&] { return !plan.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(CompletedReplies(runtime, "TxDataShardProposeResult") - before, 3u);
        plan.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/BackupTable", true), {NLs::IsBackupTable(true)});
    }

    Y_UNIT_TEST(BackupPreparedBatchSurvivesSchemeShardReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().SchemeShardConfig.SetBackupPreparedBatchSize(16);
        TBlockEvents<NSchemeShard::TEvPrivate::TEvFlushBackupReplies> flush(runtime);
        StartBackupCopy(runtime, env, 102);
        runtime.WaitFor("uncommitted PREPARED replies", [&] { return !flush.empty(); });
        flush.Stop();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, 102);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/BackupTable", true), {NLs::IsBackupTable(true)});
    }

    Y_UNIT_TEST(BackupSchemaChangedBatchOnDrop) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        StartBackupCopy(runtime, env, 102);
        env.TestWaitNotification(runtime, 102);

        runtime.GetAppData().SchemeShardConfig.SetBackupSchemaChangedBatchSize(3);
        TBlockEvents<NSchemeShard::TEvPrivate::TEvFlushBackupReplies> flush(runtime);
        TBlockEvents<TEvDataShard::TEvSchemaChangedResult> acks(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTxId() == 103;
        });
        THashSet<TActorId> expected;
        auto observe = runtime.AddObserver<TEvDataShard::TEvSchemaChanged>([&](const auto& ev) {
            if (ev->Get()->Record.GetTxId() == 103) {
                expected.insert(ev->Get()->GetSource());
            }
        });
        const auto before = CompletedReplies(runtime, "TxDataShardSchemaChanged");
        TestDropTable(runtime, 103, "/MyRoot", "BackupTable");
        runtime.WaitFor("pending SchemaChanged notifications", [&] { return !flush.empty(); });
        env.SimulateSleep(runtime, TDuration::MilliSeconds(20));
        UNIT_ASSERT_VALUES_EQUAL(CompletedReplies(runtime, "TxDataShardSchemaChanged") - before, 1u);
        UNIT_ASSERT(acks.empty());

        flush.Stop().Unblock();
        runtime.WaitFor("one ACK for each dropped shard", [&] { return acks.size() == 4; });
        UNIT_ASSERT_VALUES_EQUAL(CompletedReplies(runtime, "TxDataShardSchemaChanged") - before, 2u);
        UNIT_ASSERT_VALUES_EQUAL(expected.size(), 4u);
        for (const auto& ack : acks) {
            UNIT_ASSERT_VALUES_EQUAL(expected.erase(ack->Recipient), 1u);
        }
        UNIT_ASSERT(expected.empty());
        observe.Remove();
        acks.Stop().Unblock();
        env.TestWaitNotification(runtime, 103);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/BackupTable"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(BackupSchemaChangedBatchAcksLateGeneration) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().SchemeShardConfig.SetBackupSchemaChangedBatchSize(16);
        TBlockEvents<TEvDataShard::TEvSchemaChanged> changes(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTxId() == 102;
        });
        StartBackupCopy(runtime, env, 102);
        runtime.WaitFor("all data shards changed", [&] { return changes.size() == 8; });

        const auto before = CompletedReplies(runtime, "TxDataShardSchemaChanged");
        const auto& original = changes.front();
        const auto& record = original->Get()->Record;
        const auto restarted = runtime.AllocateEdgeActor();
        auto replay = MakeHolder<TEvDataShard::TEvSchemaChanged>(
            restarted, record.GetOrigin(), record.GetState(), record.GetTxId(),
            record.GetStep(), record.GetGeneration() + 1);
        const auto destination = original->GetRecipientRewrite();
        TBlockEvents<NSchemeShard::TEvPrivate::TEvFlushBackupReplies> flush(runtime);
        changes.Stop().Unblock();
        runtime.WaitFor("pending batch", [&] { return !flush.empty(); });
        env.SimulateSleep(runtime, TDuration::MilliSeconds(20));

        // Enqueue a new generation after the final notification in the same batch.
        runtime.Send(new IEventHandle(destination, restarted, replay.Release()), 0, true);
        env.SimulateSleep(runtime, TDuration::MilliSeconds(20));
        UNIT_ASSERT_VALUES_EQUAL(CompletedReplies(runtime, "TxDataShardSchemaChanged"), before);
        flush.Stop().Unblock();
        auto ack = runtime.GrabEdgeEvent<TEvDataShard::TEvSchemaChangedResult>(restarted);
        UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetTxId(), 102u);
        env.TestWaitNotification(runtime, 102);
        UNIT_ASSERT_VALUES_EQUAL(CompletedReplies(runtime, "TxDataShardSchemaChanged") - before, 1u);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/BackupTable", true), {NLs::IsBackupTable(true)});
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
