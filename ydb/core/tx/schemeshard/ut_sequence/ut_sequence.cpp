#include <ydb/core/tx/datashard/datashard_ut_common_kqp.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/sequenceshard/public/events.h>

using namespace NKikimr::NSchemeShard;
using namespace NKikimr;
using namespace NKikimrSchemeOp;
using namespace NSchemeShardUT_Private;

Y_UNIT_TEST_SUITE(TSequence) {

namespace {

const NKikimrSchemeOp::TColumnDescription* FindColumn(
        const NKikimrSchemeOp::TTableDescription& table, const TString& name)
{
    for (const auto& column : table.GetColumns()) {
        if (column.GetName() == name) {
            return &column;
        }
    }
    return nullptr;
}

const NKikimrSchemeOp::TTableDescription* FindCreateTable(
        const TVector<NKikimrTxDataShard::TFlatSchemeTransaction>& txs, const TString& name)
{
    for (const auto& tx : txs) {
        if (tx.HasCreateTable() && tx.GetCreateTable().GetName() == name) {
            return &tx.GetCreateTable();
        }
    }
    return nullptr;
}

NKikimrSchemeOp::TSequenceDescription ReadSequenceDescription(
        TTestActorRuntime& runtime, const TString& table, ui64 pathId)
{
    const auto selected = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
        (
            (let key '('('PathId (Uint64 '%lu))))
            (let select '('Description))
            (return (AsList
                (SetResult 'Result (SelectRow '%s key select))
            ))
        )
    )", pathId, table.c_str()));
    const auto& row = selected.GetValue().GetStruct(0).GetOptional();
    UNIT_ASSERT_C(row.HasOptional(), TStringBuilder() << "missing row in " << table);
    const auto& value = row.GetOptional().GetStruct(0);
    UNIT_ASSERT(value.HasOptional());

    NKikimrSchemeOp::TSequenceDescription description;
    UNIT_ASSERT(description.ParseFromString(value.GetOptional().GetBytes()));
    return description;
}

NKikimrScheme::TEvDescribeSchemeResult DescribePathAs(
        TTestActorRuntime& runtime,
        const TString& path,
        const NACLib::TUserToken& userToken,
        const NKikimrSchemeOp::TDescribeOptions& options = {})
{
    const auto sender = runtime.AllocateEdgeActor();
    auto request = MakeHolder<TEvTxUserProxy::TEvNavigate>();
    request->Record.SetUserToken(userToken.SerializeAsString());
    request->Record.MutableDescribePath()->SetPath(path);
    request->Record.MutableDescribePath()->MutableOptions()->CopyFrom(options);
    runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()));

    auto response = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvDescribeSchemeResult>(sender);
    return response->Get()->GetRecord();
}

NKikimrScheme::TEvDescribeSchemeResult DescribePathWithLiveSequenceState(
        TTestActorRuntime& runtime,
        const TString& path,
        const NKikimrSchemeOp::TDescribeOptions& options)
{
    const auto sender = runtime.AllocateEdgeActor();
    auto request = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(path);
    request->Record.MutableOptions()->CopyFrom(options);
    request->Record.SetUseLiveSequenceState(true);
    ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.Release());

    auto response = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvDescribeSchemeResult>(sender);
    return response->Get()->GetRecord();
}

} // anonymous namespace

    Y_UNIT_TEST(DescribeRequestHidesUserToken) {
        const TString token = "secret-token-sentinel";
        TEvSchemeShard::TEvDescribeScheme request("/MyRoot/Table");
        request.Record.SetUserToken(token);

        UNIT_ASSERT_C(!request.ToString().Contains(token), request.ToString());
    }

    Y_UNIT_TEST(DescribeForwardsOnlyAccessIdentity) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        const TString originalToken = "original-token-sentinel";
        const TString sanitizedToken = "sanitized-token-sentinel";
        const TString user = "root@builtin";
        const TString group = "group@builtin";
        NACLib::TUserToken userToken(originalToken, user, {group});
        userToken.SetSanitizedToken(sanitizedToken);
        userToken.SetSubjectType(NACLibProto::SUBJECT_TYPE_SERVICE);

        TBlockEvents<TEvSchemeShard::TEvDescribeScheme> requests(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetPath() == "/MyRoot";
        });

        const auto sender = runtime.AllocateEdgeActor();
        auto request = MakeHolder<TEvTxUserProxy::TEvNavigate>();
        request->Record.SetUserToken(userToken.SerializeAsString());
        request->Record.MutableDescribePath()->SetPath("/MyRoot");
        runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()));
        runtime.WaitFor("describe request", [&] { return !requests.empty(); });

        const auto& record = requests.front()->Get()->Record;
        UNIT_ASSERT(record.GetUseLiveSequenceState());
        UNIT_ASSERT(!record.GetUserToken().Contains(originalToken));
        UNIT_ASSERT(!record.GetUserToken().Contains(sanitizedToken));

        const NACLib::TUserToken accessIdentity(record.GetUserToken());
        UNIT_ASSERT_VALUES_EQUAL(accessIdentity.GetUserSID(), user);
        UNIT_ASSERT_VALUES_EQUAL(accessIdentity.GetOriginalUserToken(), "");
        UNIT_ASSERT_VALUES_EQUAL(accessIdentity.GetSanitizedToken(), "");
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(accessIdentity.GetSubjectType()),
            static_cast<int>(NACLibProto::SUBJECT_TYPE_UNSPECIFIED));
        UNIT_ASSERT_VALUES_EQUAL(accessIdentity.GetGroupSIDs().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(accessIdentity.GetGroupSIDs().front(), group);

        requests.Stop().Unblock();
        runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvDescribeSchemeResult>(sender);
    }

    Y_UNIT_TEST(CreateSequence) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/seq", false, NLs::PathExist);
    }

    Y_UNIT_TEST(CreateSequenceParallel) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        // Make two passes, so we test parallel creation both when
        // sequenceshard doesn't exist yet, and when it exists already
        for (int j = 0; j < 2; ++j) {
            for (int i = 4*j + 1; i <= 4*j + 4; ++i) {
                TestCreateSequence(runtime, ++txId, "/MyRoot", Sprintf(R"(
                    Name: "seq%d"
                )", i));
            }
            env.TestWaitNotification(runtime, {txId-3, txId-2, txId-1, txId});

            for (int i = 4*j + 1; i <= 4*j + 4; ++i) {
                TestLs(runtime, Sprintf("/MyRoot/seq%d", i), false, NLs::PathExist);
            }
        }
    }

    Y_UNIT_TEST(CreateSequenceSequential) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        for (int i = 1; i <= 4; ++i) {
            TestCreateSequence(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "seq%d"
            )", i));
            env.TestWaitNotification(runtime, txId);

            TestLs(runtime, Sprintf("/MyRoot/seq%d", i), false, NLs::PathExist);
        }
    }

    Y_UNIT_TEST(CreateDropRecreate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/seq", false, NLs::PathExist);

        TestDropSequence(runtime, ++txId, "/MyRoot", "seq");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/seq", false, NLs::PathNotExist);

        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/seq", false, NLs::PathExist);
    }

    Y_UNIT_TEST(CreateSequenceInsideSequenceNotAllowed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateSequence(runtime, ++txId, "/MyRoot/seq", R"(
            Name: "seq"
        )", {NKikimrScheme::StatusPathIsNotDirectory});
    }

    Y_UNIT_TEST(CreateSequenceInsideTableThenDropSequence) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateSequence(runtime, ++txId, "/MyRoot/Table", R"(
            Name: "seq"
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table/seq", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);

        TestDropSequence(runtime, ++txId, "/MyRoot/Table", "seq");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table/seq", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathNotExist);
    }

    Y_UNIT_TEST(CreateSequenceInsideTableThenDropTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateSequence(runtime, ++txId, "/MyRoot/Table", R"(
            Name: "seq"
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table/seq", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table", false, NLs::PathNotExist);
    }

    Y_UNIT_TEST(CreateSequenceInsideIndexTableNotAllowed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key"   Type: "Uint64" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateSequence(runtime, ++txId, "/MyRoot/Table/ValueIndex/indexImplTable", R"(
            Name: "seq"
        )", {NKikimrScheme::StatusNameConflict});
    }

    Y_UNIT_TEST(CreateSequencesWithIndexedTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key"   Type: "Uint64" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
            }
            SequenceDescription {
                Name: "seq1"
            }
            SequenceDescription {
                Name: "seq2"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table/seq1", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);
        TestLs(runtime, "/MyRoot/Table/seq2", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table", false, NLs::PathNotExist);
    }

    Y_UNIT_TEST(CreateTableWithDefaultFromSequence) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        // Cannot use default from sequence that doesn't exist
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key"   Type: "Uint64" DefaultFromSequence: "/MyRoot/myseq" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        // Cannot use default from sequence that doesn't match local sequences
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key"   Type: "Uint64" DefaultFromSequence: "myseq" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            SequenceDescription {
                Name: "someseq"
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table1"
                Columns { Name: "key"   Type: "Uint64" }
                Columns { Name: "value" Type: "Uint64" DefaultFromSequence: "myseq" }
                KeyColumnNames: ["key"]
            }
            SequenceDescription {
                Name: "myseq"
            }
        )");
        env.TestWaitNotification(runtime, txId);
        txId++;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table2"
                Columns { Name: "key"   Type: "Uint64" DefaultFromSequence: "myseq" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            SequenceDescription {
                Name: "myseq"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table2/myseq", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);

        // Cannot drop sequence used by a column
        TestDropSequence(runtime, ++txId, "/MyRoot/Table2", "myseq",
            {NKikimrScheme::StatusNameConflict});

        TestDropTable(runtime, ++txId, "/MyRoot", "Table2");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table2", false, NLs::PathNotExist);
    }

    // DataShard keeps its own copy of the table description and rebuilds it from its typed
    // column list, so a column property it does not know about is dropped on the next alter.
    // The sequence path of a serial column must reach the shards and survive there: during
    // replication the shard resolves it against the table path to advance the sequence.
    Y_UNIT_TEST(TableDescriptionCarriesSequenceDefault) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TVector<NKikimrTxDataShard::TFlatSchemeTransaction> captured;
        auto observer = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>(
            [&](TEvDataShard::TEvProposeTransaction::TPtr& ev) {
                const auto& record = ev->Get()->Record;
                if (record.GetTxKind() != NKikimrTxDataShard::ETransactionKind::TX_KIND_SCHEME) {
                    return;
                }
                NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
                UNIT_ASSERT(schemeTx.ParseFromString(record.GetTxBody()));
                captured.push_back(std::move(schemeTx));
            });

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key"   Type: "Uint64" DefaultFromSequence: "myseq" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            SequenceDescription {
                Name: "myseq"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Create: the sequence path travels with the column description.
        {
            const auto* table = FindCreateTable(captured, "Table");
            UNIT_ASSERT_C(table, "the table description never reached data shards");
            const auto* column = FindColumn(*table, "key");
            UNIT_ASSERT_C(column, "column 'key' is missing in the shard description");
            UNIT_ASSERT_VALUES_EQUAL(column->GetDefaultFromSequence(), "myseq");
        }

        observer.Remove();
    }

    // A fulltext index in row-id mode auto-provisions the hidden __ydb_row_id column with a
    // default from the table-local sequence. The alter that adds the column must carry that
    // path too, otherwise a replica cannot advance the sequence after the switchover.
    Y_UNIT_TEST(RowIdColumnCarriesSequenceDefault) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto& ff = runtime.GetAppData().FeatureFlags;
        ff.SetEnableFulltextIndex(true);
        ff.SetEnableCompactFulltextIndex(true);
        ff.SetEnableFulltextIndexRowId(true);
        ff.SetEnableAddUniqueIndex(true);
        ff.SetEnableUniqConstraint(true);

        TVector<NKikimrTxDataShard::TFlatSchemeTransaction> captured;
        auto observer = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>(
            [&](TEvDataShard::TEvProposeTransaction::TPtr& ev) {
                const auto& record = ev->Get()->Record;
                if (record.GetTxKind() != NKikimrTxDataShard::ETransactionKind::TX_KIND_SCHEME) {
                    return;
                }
                NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
                UNIT_ASSERT(schemeTx.ParseFromString(record.GetTxBody()));
                captured.push_back(std::move(schemeTx));
            });

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "texts"
                Columns { Name: "pk"   Type: "Utf8" NotNull: true }
                Columns { Name: "text" Type: "String" }
                KeyColumnNames: ["pk"]
            }
            IndexDescription {
                Name: "fulltext_idx"
                KeyColumnNames: ["text"]
                Type: EIndexTypeGlobalFulltextCompact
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
        )");
        env.TestWaitNotification(runtime, txId);

        // The impl tables of a fulltext index also have a __ydb_row_id column, so only the main
        // table body is checked here.
        const auto findRowIdTable = [&]() -> const NKikimrSchemeOp::TTableDescription* {
            for (const auto& tx : captured) {
                if (tx.HasAlterTable() && tx.GetAlterTable().GetName() == "texts"
                        && FindColumn(tx.GetAlterTable(), NTableIndex::NFulltext::RowIdColumn)) {
                    return &tx.GetAlterTable();
                }
                if (tx.HasCreateTable() && tx.GetCreateTable().GetName() == "texts"
                        && FindColumn(tx.GetCreateTable(), NTableIndex::NFulltext::RowIdColumn)) {
                    return &tx.GetCreateTable();
                }
            }
            return nullptr;
        };

        // The index is created together with the table, so the column arrives at the data shards
        // either in the create table body or in a follow-up alter of the provisioning pipeline.
        for (int i = 0; i < 60 && !findRowIdTable(); ++i) {
            runtime.SimulateSleep(TDuration::Seconds(1));
        }

        const auto* table = findRowIdTable();
        UNIT_ASSERT_C(table, "the __ydb_row_id column was never sent to data shards");

        const auto* column = FindColumn(*table, NTableIndex::NFulltext::RowIdColumn);
        UNIT_ASSERT(column);
        UNIT_ASSERT_VALUES_EQUAL(column->GetDefaultFromSequence(), NTableIndex::NFulltext::RowIdSequenceName);
        UNIT_ASSERT(column->GetNotNull());

        observer.Remove();
    }

    // A user may only get a column sequence through SERIAL: the sequence has to be generated for the
    // column and must not set an arbitrary position.
    Y_UNIT_TEST(CreateTableWithSerialSequence) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "id"    Type: "Uint64" DefaultFromSequence: "_serial_column_id" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["id"]
            }
            SequenceDescription {
                Name: "_serial_column_id"
                MinValue: 1
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table/_serial_column_id",
            TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);
    }

    // Custom sequence parameters are not rejected internally.
    Y_UNIT_TEST(CreateTableWithCustomSequence) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "id" Type: "Uint64" DefaultFromSequence: "myseq" }
                KeyColumnNames: ["id"]
            }
            SequenceDescription {
                Name: "myseq"
                SetVal { NextValue: 1000 NextUsed: true }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table/myseq", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);

        auto table = DescribePath(runtime, "/MyRoot/Table").GetPathDescription().GetTable();
        const auto* column = FindColumn(table, "id");
        UNIT_ASSERT(column);
        UNIT_ASSERT_VALUES_EQUAL(column->GetDefaultFromSequence(), "myseq");
    }

    // A fulltext index in row-id mode relies on two sequences: `_seq___ydb_row_id` on the main table
    // (provides the doc id) and `__ydb_gen_sequence` on the index impl table (generation of posting
    // rows). Both have to be visible in the describes, because a replication destination recreates
    // them from there.
    Y_UNIT_TEST(FulltextRowIdIndexSequences) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto& ff = runtime.GetAppData().FeatureFlags;
        ff.SetEnableFulltextIndex(true);
        ff.SetEnableCompactFulltextIndex(true);
        ff.SetEnableFulltextIndexRowId(true);
        ff.SetEnableAddUniqueIndex(true);
        ff.SetEnableUniqConstraint(true);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "texts"
                Columns { Name: "pk"   Type: "Utf8" NotNull: true }
                Columns { Name: "text" Type: "String" }
                KeyColumnNames: ["pk"]
            }
            IndexDescription {
                Name: "fulltext_idx"
                KeyColumnNames: ["text"]
                Type: EIndexTypeGlobalFulltextCompact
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
        )");
        env.TestWaitNotification(runtime, txId);

        // The main table owns the sequence that generates doc ids.
        {
            auto table = DescribePath(runtime, "/MyRoot/texts").GetPathDescription().GetTable();
            const auto* column = FindColumn(table, NTableIndex::NFulltext::RowIdColumn);
            UNIT_ASSERT_C(column, "the row-id column was not provisioned");
            UNIT_ASSERT_VALUES_EQUAL(column->GetDefaultFromSequence(), NTableIndex::NFulltext::RowIdSequenceName);

            UNIT_ASSERT_VALUES_EQUAL(table.SequencesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(table.GetSequences(0).GetName(), NTableIndex::NFulltext::RowIdSequenceName);
        }

        // The index impl table owns the sequence that generates posting generations.
        {
            const TString implTablePath = TStringBuilder()
                << "/MyRoot/texts/fulltext_idx/" << NTableIndex::ImplTable;
            auto table = DescribePrivatePath(runtime, implTablePath).GetPathDescription().GetTable();
            const auto* column = FindColumn(table, NTableIndex::NFulltext::GenColumn);
            UNIT_ASSERT_C(column, "the generation column was not found");
            UNIT_ASSERT_VALUES_EQUAL(column->GetDefaultFromSequence(), NTableIndex::NFulltext::GenSequence);

            UNIT_ASSERT_VALUES_EQUAL(table.SequencesSize(), 1);
            const auto& sequence = table.GetSequences(0);
            UNIT_ASSERT_VALUES_EQUAL(sequence.GetName(), NTableIndex::NFulltext::GenSequence);
            UNIT_ASSERT_VALUES_EQUAL(sequence.GetIncrement(), -1);
        }
    }

    Y_UNIT_TEST(AlterTableDropColumnWithSequence) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key"   Type: "Uint64" }
                Columns { Name: "value" Type: "Uint64" DefaultFromSequence: "myseq" }
                KeyColumnNames: ["key"]
            }
            SequenceDescription {
                Name: "myseq"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table/myseq", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);

        // Dropping the serial column drops its backing child sequence in the same operation.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            DropColumns { Name: "value" }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table/myseq", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathNotExist);
        TestLs(runtime, "/MyRoot/Table", false, NLs::PathExist);

        // The sequence path is really freed: its name can be reused under the table.
        TestCreateSequence(runtime, ++txId, "/MyRoot/Table", R"(
            Name: "myseq"
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table/myseq", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);
    }

    Y_UNIT_TEST(CreateTableWithDefaultFromSequenceAndIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key"   Type: "Uint64" DefaultFromSequence: "myseq" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
            }
            SequenceDescription {
                Name: "myseq"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table/ValueIndex", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);
        TestLs(runtime, "/MyRoot/Table/myseq", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/Table", false, NLs::PathNotExist);
    }

    Y_UNIT_TEST(CopyTableWithSequence) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key"   Type: "Uint64" DefaultFromSequence: "myseq" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
            }
            SequenceDescription {
                Name: "myseq"
            }
        )");

        env.TestWaitNotification(runtime, txId);

        TestCopyTable(runtime, ++txId, "/MyRoot", "copy", "/MyRoot/Table");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/copy/myseq", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AlterSequence) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/seq", true),
            {
                NLs::SequenceIncrement(1),
                NLs::SequenceMinValue(1),
                NLs::SequenceCache(1),
                NLs::SequenceStartValue(1),
                NLs::SequenceCycle(false)
            }
        );

        auto value = DoNextVal(runtime, "/MyRoot/seq");
        UNIT_ASSERT_VALUES_EQUAL(value, 1);

        value = DoNextVal(runtime, "/MyRoot/seq");
        UNIT_ASSERT_VALUES_EQUAL(value, 2);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Increment: 2
            MaxValue: 5
            MinValue: 2
            Cache: 1
            StartValue: 2
            Cycle: true
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/seq", true),
                {
                    NLs::SequenceIncrement(2),
                    NLs::SequenceMaxValue(5),
                    NLs::SequenceMinValue(2),
                    NLs::SequenceCache(1),
                    NLs::SequenceStartValue(2),
                    NLs::SequenceCycle(true)
                }
        );

        value = DoNextVal(runtime, "/MyRoot/seq");
        UNIT_ASSERT_VALUES_EQUAL(value, 3);

        value = DoNextVal(runtime, "/MyRoot/seq");
        UNIT_ASSERT_VALUES_EQUAL(value, 5);

        value = DoNextVal(runtime, "/MyRoot/seq");
        UNIT_ASSERT_VALUES_EQUAL(value, 2);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Cycle: false
            MaxValue: 4
        )");
        env.TestWaitNotification(runtime, txId);

        value = DoNextVal(runtime, "/MyRoot/seq");
        UNIT_ASSERT_VALUES_EQUAL(value, 4);

        DoNextVal(runtime, "/MyRoot/seq", Ydb::StatusIds::SCHEME_ERROR);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Cycle: false
            MinValue: 7
        )", {{NKikimrScheme::StatusInvalidParameter, "MINVALUE (7) must be less than MAXVALUE (4)"}});

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Cycle: false
            MinValue: 3
        )", {{NKikimrScheme::StatusInvalidParameter, "START value (2) cannot be less than MINVALUE (3)"}});

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Cycle: false
            MinValue: 3
            StartValue: 3
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Cycle: false
            MinValue: 3
            MaxValue: 2
        )", {{NKikimrScheme::StatusInvalidParameter, "MINVALUE (3) must be less than MAXVALUE (2)"}});

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Cycle: false
            MinValue: 1
            MaxValue: 65000
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            DataType: "Int16"
        )", {{NKikimrScheme::StatusInvalidParameter, "MAXVALUE (65000) is out of range for sequence data type Int16"}});

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            DataType: "Int32"
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            MaxValue: 2147483647
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            DataType: "Int16"
        )", {{NKikimrScheme::StatusInvalidParameter, "MAXVALUE (2147483647) is out of range for sequence data type Int16"}});

        // The type may only be narrowed together with an explicit MAXVALUE that fits it.
        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            DataType: "Int16"
            MaxValue: 32767
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            DataType: "Int64"
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            MaxValue: 2147483648
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            DataType: "Int32"
        )", {{NKikimrScheme::StatusInvalidParameter, "MAXVALUE (2147483648) is out of range for sequence data type Int32"}});

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            DataType: "Int16"
        )", {{NKikimrScheme::StatusInvalidParameter, "MAXVALUE (2147483648) is out of range for sequence data type Int16"}});

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            MaxValue: 9223372036854775807
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            DataType: "Int16"
        )", {{NKikimrScheme::StatusInvalidParameter, "MAXVALUE (9223372036854775807) is out of range for sequence data type Int16"}});

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            DataType: "Int16"
            MaxValue: 32767
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Restart: true
            SetVal {
                NextValue: 77
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Nothing was asked to change, so the bounds must stay untouched.
        TestDescribeResult(DescribePath(runtime, "/MyRoot/seq", true),
            {
                NLs::SequenceMaxValue(32767),
                NLs::SequenceMinValue(1)
            }
        );

        value = DoNextVal(runtime, "/MyRoot/seq");
        UNIT_ASSERT_VALUES_EQUAL(value, 77);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Increment: 0
        )", {{NKikimrScheme::StatusInvalidParameter, "INCREMENT must not be zero"}});

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Restart: true
            SetVal {
                NextValue: 650000
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "RESTART value (650000) cannot be greater than MAXVALUE (32767)"}});

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Restart: true
            StartValue: 305
        )");
        env.TestWaitNotification(runtime, txId);

        value = DoNextVal(runtime, "/MyRoot/seq");
        UNIT_ASSERT_VALUES_EQUAL(value, 305);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Increment: 650000
        )");
        env.TestWaitNotification(runtime, txId);

        DoNextVal(runtime, "/MyRoot/seq", Ydb::StatusIds::SCHEME_ERROR);
    }

    Y_UNIT_TEST(AlterSequencePersistsOnlyCurrentRestartIntent) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            SetVal {
                NextValue: 100
            }
        )");
        env.TestWaitNotification(runtime, txId);
        const ui64 pathId = DescribePath(runtime, "/MyRoot/seq").GetPathId();

        TBlockEvents<NSequenceShard::TEvSequenceShard::TEvUpdateSequence> updates(runtime);
        AsyncAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Increment: 5
        )");
        runtime.WaitFor("sequence update blocked", [&] { return !updates.empty(); });

        const auto description = ReadSequenceDescription(runtime, "SequencesAlters", pathId);
        UNIT_ASSERT(!description.HasSetVal());

        updates.Unblock();
        env.TestWaitNotification(runtime, txId);

        const auto stable = ReadSequenceDescription(runtime, "Sequences", pathId);
        UNIT_ASSERT(stable.HasSetVal());
        UNIT_ASSERT_VALUES_EQUAL(stable.GetSetVal().GetNextValue(), 100);
        UNIT_ASSERT_VALUES_EQUAL(stable.GetSetVal().GetNextUsed(), false);
    }

    Y_UNIT_TEST(AlterSequenceKeepsAppliedRestartCheckpoint) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
        )");
        env.TestWaitNotification(runtime, txId);
        const ui64 pathId = DescribePath(runtime, "/MyRoot/seq").GetPathId();

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq"
            Restart: true
            SetVal {
                NextValue: 100
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto description = ReadSequenceDescription(runtime, "Sequences", pathId);
        UNIT_ASSERT(!description.HasRestart());
        UNIT_ASSERT(description.HasSetVal());
        UNIT_ASSERT_VALUES_EQUAL(description.GetSetVal().GetNextValue(), 100);
        UNIT_ASSERT_VALUES_EQUAL(description.GetSetVal().GetNextUsed(), false);
        UNIT_ASSERT_VALUES_EQUAL(DoNextVal(runtime, "/MyRoot/seq"), 100);
    }

    Y_UNIT_TEST(DescribeTableReturnsLiveSequenceValue) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "external"
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "id" Type: "Uint64" DefaultFromSequence: "seq1" }
                Columns { Name: "value1" Type: "Uint64" }
                Columns { Name: "value2" Type: "Uint64" DefaultFromSequence: "seq2" }
                KeyColumnNames: ["id"]
            }
            SequenceDescription {
                Name: "seq1"
                Cache: 0
            }
            SequenceDescription {
                Name: "seq2"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        {
            NKikimrSchemeOp::TDescribeOptions options;
            options.SetReturnSetVal(true);
            const auto describe = DescribePathWithLiveSequenceState(
                runtime, "/MyRoot/Table", options);
            UNIT_ASSERT_VALUES_EQUAL(describe.GetStatus(), NKikimrScheme::StatusSuccess);

            bool found = false;
            for (const auto& sequence : describe.GetPathDescription().GetTable().GetSequences()) {
                if (sequence.GetName() == "seq1") {
                    UNIT_ASSERT(sequence.HasSetVal());
                    UNIT_ASSERT_VALUES_EQUAL(sequence.GetSetVal().GetNextValue(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(sequence.GetSetVal().GetNextUsed(), false);
                    found = true;
                }
            }
            UNIT_ASSERT(found);
        }

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "value1" DefaultFromSequence: "/MyRoot/Table/seq1" }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "value2" DefaultFromSequence: "/MyRoot/external" }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot/Table", R"(
            Name: "seq1"
            Restart: true
            SetVal {
                NextValue: 100
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot/Table", R"(
            Name: "seq2"
            Restart: true
            SetVal {
                NextValue: 200
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "external"
            Restart: true
            SetVal {
                NextValue: 300
            }
        )");
        env.TestWaitNotification(runtime, txId);

        NKikimrSchemeOp::TDescribeOptions options;
        options.SetReturnSetVal(true);
        const auto describe = DescribePathWithLiveSequenceState(
            runtime, "/MyRoot/Table", options);
        UNIT_ASSERT_VALUES_EQUAL(describe.GetStatus(), NKikimrScheme::StatusSuccess);

        const auto& sequences = describe.GetPathDescription().GetTable().GetSequences();
        UNIT_ASSERT_VALUES_EQUAL(sequences.size(), 4);

        ui32 seq1Count = 0;
        ui32 seq2Count = 0;
        ui32 externalCount = 0;
        for (const auto& sequence : sequences) {
            UNIT_ASSERT(sequence.HasSetVal());
            UNIT_ASSERT_VALUES_EQUAL(sequence.GetSetVal().GetNextUsed(), false);
            if (sequence.GetName() == "seq1" || sequence.GetName() == "/MyRoot/Table/seq1") {
                UNIT_ASSERT_VALUES_EQUAL(sequence.GetSetVal().GetNextValue(), 100);
                ++seq1Count;
            } else if (sequence.GetName() == "seq2") {
                UNIT_ASSERT_VALUES_EQUAL(sequence.GetSetVal().GetNextValue(), 200);
                ++seq2Count;
            } else if (sequence.GetName() == "/MyRoot/external") {
                UNIT_ASSERT_VALUES_EQUAL(sequence.GetSetVal().GetNextValue(), 300);
                ++externalCount;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(seq1Count, 2);
        UNIT_ASSERT_VALUES_EQUAL(seq2Count, 1);
        UNIT_ASSERT_VALUES_EQUAL(externalCount, 1);
    }

    Y_UNIT_TEST(DescribeTableReadsSequenceInSubDomain) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/Tenant", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "id" Type: "Uint64" DefaultFromSequence: "seq" }
                KeyColumnNames: ["id"]
            }
            SequenceDescription {
                Name: "seq"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot/Tenant/Table", R"(
            Name: "seq"
            Restart: true
            SetVal {
                NextValue: 100
            }
        )");
        env.TestWaitNotification(runtime, txId);

        NKikimrSchemeOp::TDescribeOptions options;
        options.SetReturnSetVal(true);
        const auto describe = DescribePathWithLiveSequenceState(
            runtime, "/MyRoot/Tenant/Table", options);
        UNIT_ASSERT_VALUES_EQUAL(describe.GetStatus(), NKikimrScheme::StatusSuccess);

        const auto& sequence = describe.GetPathDescription().GetTable().GetSequences(0);
        UNIT_ASSERT(sequence.HasSetVal());
        UNIT_ASSERT_VALUES_EQUAL(sequence.GetSetVal().GetNextValue(), 100);
        UNIT_ASSERT_VALUES_EQUAL(sequence.GetSetVal().GetNextUsed(), false);
    }

    Y_UNIT_TEST(DescribeTableWithoutLiveCapabilityUsesStoredValue) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "id" Type: "Uint64" DefaultFromSequence: "seq" }
                KeyColumnNames: ["id"]
            }
            SequenceDescription {
                Name: "seq"
                Cache: 1
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot/Table", R"(
            Name: "seq"
            Restart: true
            SetVal {
                NextValue: 100
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const ui64 pathId = DescribePath(runtime, "/MyRoot/Table/seq").GetPathId();
        const auto stored = ReadSequenceDescription(runtime, "Sequences", pathId);
        UNIT_ASSERT(stored.HasSetVal());
        UNIT_ASSERT_VALUES_EQUAL(DoNextVal(runtime, "/MyRoot/Table/seq"), 100);

        NKikimrSchemeOp::TDescribeOptions options;
        options.SetReturnSetVal(true);
        const auto describe = DescribePath(runtime, "/MyRoot/Table", options);
        UNIT_ASSERT_VALUES_EQUAL(describe.GetStatus(), NKikimrScheme::StatusSuccess);

        const auto& sequence = describe.GetPathDescription().GetTable().GetSequences(0);
        UNIT_ASSERT(sequence.HasSetVal());
        UNIT_ASSERT_VALUES_EQUAL(
            sequence.GetSetVal().GetNextValue(), stored.GetSetVal().GetNextValue());
        UNIT_ASSERT_VALUES_EQUAL(
            sequence.GetSetVal().GetNextUsed(), stored.GetSetVal().GetNextUsed());

        const auto live = DescribePathWithLiveSequenceState(runtime, "/MyRoot/Table", options);
        const auto& liveSequence = live.GetPathDescription().GetTable().GetSequences(0);
        UNIT_ASSERT_VALUES_EQUAL(liveSequence.GetSetVal().GetNextValue(), 101);
        UNIT_ASSERT_VALUES_EQUAL(liveSequence.GetSetVal().GetNextUsed(), false);
    }

    Y_UNIT_TEST(DescribeTableChecksSequenceAccessForLiveValue) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "id" Type: "Uint64" DefaultFromSequence: "seq" }
                KeyColumnNames: ["id"]
            }
            SequenceDescription {
                Name: "seq"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const TString user = "reader@builtin";
        NACLib::TDiffACL acl;
        acl.AddAccess(NACLib::EAccessType::Allow, NACLib::DescribeSchema, user);
        AsyncModifyACL(runtime, ++txId, "/MyRoot", "Table", acl.SerializeAsString(), "");
        env.TestWaitNotification(runtime, txId);

        const NACLib::TUserToken userToken(user, {});
        UNIT_ASSERT_VALUES_EQUAL(
            DescribePathAs(runtime, "/MyRoot/Table", userToken).GetStatus(),
            NKikimrScheme::StatusSuccess);

        NKikimrSchemeOp::TDescribeOptions options;
        options.SetReturnSetVal(true);
        UNIT_ASSERT_VALUES_EQUAL(
            DescribePathAs(runtime, "/MyRoot/Table", userToken, options).GetStatus(),
            NKikimrScheme::StatusAccessDenied);
    }

    Y_UNIT_TEST(DescribeTableRejectsMixedSequenceState) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "id" Type: "Uint64" DefaultFromSequence: "seq" }
                KeyColumnNames: ["id"]
            }
            SequenceDescription {
                Name: "seq"
                MaxValue: 100
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TBlockEvents<NSequenceShard::TEvSequenceShard::TEvGetSequence> getSequence(runtime);
        const auto sender = runtime.AllocateEdgeActor();
        auto* request = new TEvSchemeShard::TEvDescribeScheme("/MyRoot/Table");
        request->Record.MutableOptions()->SetReturnSetVal(true);
        request->Record.SetUseLiveSequenceState(true);
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request);
        runtime.WaitFor("sequence read blocked", [&] { return !getSequence.empty(); });

        TestAlterSequence(runtime, ++txId, "/MyRoot/Table", R"(
            Name: "seq"
            MaxValue: 1000
            Restart: true
            SetVal {
                NextValue: 500
            }
        )");
        env.TestWaitNotification(runtime, txId);

        getSequence.Stop().Unblock();
        auto response = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvDescribeSchemeResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->GetRecord().GetStatus(), NKikimrScheme::StatusNotAvailable);

        NKikimrSchemeOp::TDescribeOptions options;
        options.SetReturnSetVal(true);
        const auto describe = DescribePathWithLiveSequenceState(
            runtime, "/MyRoot/Table", options);
        UNIT_ASSERT_VALUES_EQUAL(describe.GetStatus(), NKikimrScheme::StatusSuccess);
        const auto& sequence = describe.GetPathDescription().GetTable().GetSequences(0);
        UNIT_ASSERT_VALUES_EQUAL(sequence.GetMaxValue(), 1000);
        UNIT_ASSERT_VALUES_EQUAL(sequence.GetSetVal().GetNextValue(), 500);
    }

    // A serial column sequence is created with the column's type bounds as an explicit MAXVALUE but
    // without a sequence data type, so the stored type defaults to Int64 (see GetDefaultFromSequences
    // in the KQP gateway). An ALTER SEQUENCE that does not ask to change the bounds must not replace
    // them with the stored type defaults.
    Y_UNIT_TEST(AlterSequenceKeepsSerialColumnBounds) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "myseq"
            MinValue: 1
            MaxValue: 32767
            Cycle: false
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "myseq"
            StartValue: 5
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/myseq", true),
            {
                NLs::SequenceMinValue(1),
                NLs::SequenceMaxValue(32767),
                NLs::SequenceStartValue(5)
            }
        );

        TestAlterSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "myseq"
            Increment: 2
            Restart: true
            SetVal {
                NextValue: 10
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/myseq", true),
            {
                NLs::SequenceMinValue(1),
                NLs::SequenceMaxValue(32767),
                NLs::SequenceIncrement(2)
            }
        );
    }

    Y_UNIT_TEST(AlterTableSetDefaultFromSequence) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SEQUENCESHARD, NActors::NLog::PRI_TRACE);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table1"
                Columns { Name: "key"   Type: "Int64" }
                Columns { Name: "value1" Type: "Int64" }
                Columns { Name: "value2" Type: "Int32" }
                KeyColumnNames: ["key"]
            }
        )");

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "key"   Type: "Int64" }
            Columns { Name: "value1" Type: "Int64" }
            Columns { Name: "value2" Type: "Int64" }
            KeyColumnNames: ["key"]
        )");

        env.TestWaitNotification(runtime, txId);

        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq1"
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(
            Name: "seq2"
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" DefaultFromSequence: "/MyRoot/seq1" }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "value1" DefaultFromSequence: "/MyRoot/seq1" }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "value2" DefaultFromSequence: "/MyRoot/seq1" }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "value1" DefaultFromSequence: "/MyRoot/seq1" }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "value2" DefaultFromSequence: "/MyRoot/seq1" }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "value1" DefaultFromSequence: "/MyRoot/seq3" }
        )", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});

        auto table1 = DescribePath(runtime, "/MyRoot/Table1")
            .GetPathDescription()
            .GetTable();

        for (const auto& column: table1.GetColumns()) {
            UNIT_ASSERT(column.HasDefaultFromSequence());
            UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromSequence(), "/MyRoot/seq1");

            TestDescribeResult(DescribePath(runtime, column.GetDefaultFromSequence()),
                {
                    NLs::SequenceName("seq1"),
                }
            );
        }

        auto table2 = DescribePath(runtime, "/MyRoot/Table2")
            .GetPathDescription()
            .GetTable();

        for (const auto& column: table2.GetColumns()) {
            if (column.GetName() == "key") {
                continue;
            }
            UNIT_ASSERT(column.HasDefaultFromSequence());
            UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromSequence(), "/MyRoot/seq1");

            TestDescribeResult(DescribePath(runtime, column.GetDefaultFromSequence()),
                {
                    NLs::SequenceName("seq1"),
                }
            );
        }

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "value1" DefaultFromSequence: "/MyRoot/seq2" }
        )");
        env.TestWaitNotification(runtime, txId);

        table2 = DescribePath(runtime, "/MyRoot/Table2")
            .GetPathDescription()
            .GetTable();

        for (const auto& column: table2.GetColumns()) {
            if (column.GetName() == "key") {
                continue;
            }
            if (column.GetName() == "value1") {
                UNIT_ASSERT(column.HasDefaultFromSequence());
                UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromSequence(), "/MyRoot/seq2");

                TestDescribeResult(DescribePath(runtime, column.GetDefaultFromSequence()),
                    {
                        NLs::SequenceName("seq2"),
                    }
                );
            } else if (column.GetName() == "value2") {
                UNIT_ASSERT(column.HasDefaultFromSequence());
                UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromSequence(), "/MyRoot/seq1");

                TestDescribeResult(DescribePath(runtime, column.GetDefaultFromSequence()),
                    {
                        NLs::SequenceName("seq1"),
                    }
                );
            }
        }

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "key" DefaultFromSequence: "/MyRoot/seq2" }
            Columns { Name: "value1" EmptyDefault: NULL_VALUE }
        )");
        env.TestWaitNotification(runtime, txId);

        table2 = DescribePath(runtime, "/MyRoot/Table2")
            .GetPathDescription()
            .GetTable();

        for (const auto& column: table2.GetColumns()) {
            if (column.GetName() == "key") {
                UNIT_ASSERT(column.HasDefaultFromSequence());
                UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromSequence(), "/MyRoot/seq2");

                TestDescribeResult(DescribePath(runtime, column.GetDefaultFromSequence()),
                    {
                        NLs::SequenceName("seq2"),
                    }
                );
            }
            if (column.GetName() == "value1") {
                UNIT_ASSERT(!column.HasDefaultFromSequence());
                UNIT_ASSERT(!column.HasDefaultFromLiteral());
            } else if (column.GetName() == "value2") {
                UNIT_ASSERT(column.HasDefaultFromSequence());
                UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromSequence(), "/MyRoot/seq1");

                TestDescribeResult(DescribePath(runtime, column.GetDefaultFromSequence()),
                    {
                        NLs::SequenceName("seq1"),
                    }
                );
            }
        }

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" EmptyDefault: NULL_VALUE }
        )");
        env.TestWaitNotification(runtime, txId);

        table1 = DescribePath(runtime, "/MyRoot/Table1")
            .GetPathDescription()
            .GetTable();

        for (const auto& column: table1.GetColumns()) {
            if (column.GetName() == "key") {
                UNIT_ASSERT(!column.HasDefaultFromSequence());
                UNIT_ASSERT(!column.HasDefaultFromLiteral());
            }
            if (column.GetName() == "value1") {
                UNIT_ASSERT(column.HasDefaultFromSequence());
                UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromSequence(), "/MyRoot/seq1");

                TestDescribeResult(DescribePath(runtime, column.GetDefaultFromSequence()),
                    {
                        NLs::SequenceName("seq1"),
                    }
                );
            }
        }

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table3"
            Columns { Name: "key"   Type: "Int64" }
            Columns { Name: "value" Type: "Bool" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table3"
            Columns { Name: "value" DefaultFromSequence: "/MyRoot/seq1" }
        )", {{NKikimrScheme::StatusInvalidParameter, "Column 'value' is of type Bool but default expression is of type Int64"}});
    }

} // Y_UNIT_TEST_SUITE(TSequence)
