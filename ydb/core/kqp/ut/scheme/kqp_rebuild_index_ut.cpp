#include <ydb/core/base/fulltext.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/ut/indexes/common/kqp_indexes_compact_common.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers/runtime.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/tx_processing.h>

#include <util/generic/map.h>
#include <util/string/escape.h>
#include <util/string/subst.h>

#include <algorithm>
#include <atomic>
#include <memory>

namespace NKikimr::NKqp {
namespace {

using namespace NYdb;
using namespace NYdb::NQuery;

struct TRebuildIndexCase {
    TString Definition;
    TString Read;
    bool Unique = false;
    bool Vector = false;
    TString ReadMoved;
};

TRebuildIndexCase SecondaryIndex(TStringBuf mode) {
    return {
        TStringBuilder() << "GLOBAL " << mode << " ON (Text) COVER (Value)",
        R"(SELECT Key, Value FROM `/Root/TestTable` VIEW idx
            WHERE Text >= "alpha" AND Text < "beta" ORDER BY Key;)",
        mode == "UNIQUE", false,
        R"(SELECT Key, Value FROM `/Root/TestTable` VIEW idx WHERE Text = "beta four" ORDER BY Key;)"
    };
}

TRebuildIndexCase VectorIndex(bool prefixed) {
    return {
        TStringBuilder() << "GLOBAL USING vector_kmeans_tree ON ("
            << (prefixed ? "Bucket, " : "") << "Embedding) COVER (Value) "
            << "WITH (distance=cosine, vector_type=uint8, vector_dimension=2, clusters=2, levels=1)",
        TStringBuilder() << "SELECT Key, Value FROM `/Root/TestTable` VIEW idx "
            << (prefixed ? "WHERE Bucket = 7u " : "")
            << R"(ORDER BY Knn::CosineDistance(Embedding, "\x01\x01\x02") LIMIT 1;)",
        false, true, {}
    };
}

TRebuildIndexCase FulltextIndex(bool relevance, bool prefixed = false) {
    return {
        TStringBuilder() << "GLOBAL USING fulltext_" << (relevance ? "relevance" : "plain")
            << " ON (" << (prefixed ? "Bucket, " : "") << "Text) COVER (Value) WITH (tokenizer=standard, use_filter_lowercase=true)",
        TStringBuilder() << "SELECT Key, Value FROM `/Root/TestTable` VIEW idx WHERE "
            << (prefixed ? "Bucket = 7u AND " : "")
            << (relevance ? "FulltextScore(Text, \"alpha\") > 0" : "FulltextMatch(Text, \"alpha\")")
            << " ORDER BY Key;",
        false, false,
        TStringBuilder() << "SELECT Key, Value FROM `/Root/TestTable` VIEW idx WHERE "
            << (prefixed ? "Bucket = 7u AND " : "")
            << (relevance ? "FulltextScore(Text, \"beta\") > 0" : "FulltextMatch(Text, \"beta\")")
            << " ORDER BY Key;"
    };
}

TRebuildIndexCase JsonIndex() {
    return {
        "GLOBAL USING json ON (Payload)",
        R"(SELECT Key, Value FROM `/Root/TestTable` VIEW idx
            WHERE JSON_VALUE(Payload, '$.tag' RETURNING Utf8) == "alpha"u ORDER BY Key;)",
        false, false,
        R"(SELECT Key, Value FROM `/Root/TestTable` VIEW idx
            WHERE JSON_VALUE(Payload, '$.tag' RETURNING Utf8) == "beta"u ORDER BY Key;)"
    };
}

TKikimrSettings RebuildSettings(bool compact, bool onlineUnique, bool streamWrite) {
    auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
    auto& flags = settings.FeatureFlags;
    flags.SetEnableAddUniqueIndex(true);
    flags.SetEnableOnlineAddUniqueIndex(onlineUnique);
    flags.SetEnableFulltextIndex(true);
    flags.SetEnableSuperLemmer(true);
    flags.SetEnableCompactFulltextIndex(compact);
    flags.SetEnableJsonIndex(true);
    flags.SetEnableJsonIndexAutoSelect(true);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(streamWrite);
    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(
        NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    return settings;
}

void TestRebuildConcurrency(const TRebuildIndexCase& index, bool compact = false,
    bool onlineUnique = true, bool streamWrite = true)
{
    TKikimrRunner kikimr(RebuildSettings(compact, onlineUnique, streamWrite)
        .SetEnableRebuildIndex(index.Vector)
        .SetEnableRebuildGlobalSyncIndexes(!index.Vector));
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });
    auto session = kikimr.RunCall([&] { return db.GetSession().GetValueSync().GetSession(); });
    auto ddl = [&](const TString& sql, EStatus expected = EStatus::SUCCESS) {
        Cerr << "DDL: " << sql << Endl;
        auto result = kikimr.RunCall([&] {
            return db.ExecuteQuery(sql, TTxControl::NoTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expected, sql << ": " << result.GetIssues().ToString());
        return result;
    };
    auto execute = [&](const TString& sql, EStatus expected = EStatus::SUCCESS) {
        Cerr << "SQL: " << sql << Endl;
        auto result = kikimr.RunCall([&] {
            return session.ExecuteQuery(sql, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expected, sql << ": " << result.GetIssues().ToString());
        return result;
    };
    auto checkTable = [&](const TString& expected) {
        auto result = execute("SELECT Key, Value FROM `/Root/TestTable` ORDER BY Key;");
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
    };
    auto checkIndexQuery = [&](const TString& query, const TString& expectedRows) {
        Cerr << "Index query: " << query << Endl;
        auto read = [&] {
            return kikimr.RunCall([&] {
                return session.ExecuteQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            });
        };
        auto result = read();
        if (result.GetStatus() == EStatus::ABORTED) {
            // Initiating/finalizing the replacement invalidates cached query plans.
            result = read();
        }
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson(expectedRows, FormatResultSetYson(result.GetResultSet(0)), query);
    };
    auto checkIndex = [&](const TString& expectedRows, const TString& expectedNearest,
        const TString& expectedMoved = "[]") {
        checkIndexQuery(index.Read, index.Vector ? expectedNearest : expectedRows);
        if (!index.ReadMoved.empty()) {
            checkIndexQuery(index.ReadMoved, expectedMoved);
        }
    };
    auto checkVectorPostings = [&](const TString& expectedRows, const TString& name = "idx") {
        if (index.Vector) {
            auto result = execute(TStringBuilder() << "SELECT Key, Value FROM `/Root/TestTable/"
                << name << "/indexImplPostingTable` ORDER BY Key;");
            CompareYson(expectedRows, FormatResultSetYson(result.GetResultSet(0)));
        }
    };

    ddl(R"(
        CREATE TABLE `/Root/TestTable` (
            Key Uint64 NOT NULL,
            Bucket Uint64 NOT NULL,
            Text String,
            Value String,
            Embedding String,
            Payload JsonDocument,
            Spare String,
            PRIMARY KEY (Key)
        );
    )");
    execute(R"(
        UPSERT INTO `/Root/TestTable` (Key, Bucket, Text, Value, Embedding, Payload) VALUES
            (1u, 7u, "alpha one", "one", "\x01\x01\x02", JsonDocument('{"tag":"alpha"}')),
            (2u, 7u, "alpha two", "two", "\x01\x04\x02", JsonDocument('{"tag":"alpha"}')),
            (3u, 7u, "alpha three", "three", "\x04\x01\x02", JsonDocument('{"tag":"alpha"}')),
            (4u, 7u, "alpha four", "four", "\x01\x08\x02", JsonDocument('{"tag":"alpha"}'));
    )");
    ddl(TStringBuilder() << "ALTER TABLE `/Root/TestTable` ADD INDEX idx " << index.Definition << ";");
    // Partial writes must preserve unique keys both before and during rebuilding.
    execute("UPDATE `/Root/TestTable` SET Value = 'one' WHERE Key = 1u;");
    execute("UPSERT INTO `/Root/TestTable` (Key, Bucket, Value) VALUES (3u, 7u, 'three');");
    const TString initial = R"([[1u;["one"]];[2u;["two"]];[3u;["three"]];[4u;["four"]]])";
    checkIndex(initial, R"([[1u;["one"]]])");
    checkVectorPostings(initial);

    auto openTransaction = [&] {
        Cerr << "Opening interactive transaction session" << Endl;
        auto txSession = kikimr.RunCall([&] { return db.GetSession().GetValueSync().GetSession(); });
        Cerr << "Reading in interactive transaction" << Endl;
        auto result = kikimr.RunCall([&] {
            return txSession.ExecuteQuery("SELECT Key, Value FROM `/Root/TestTable` WHERE Key = 1u;",
                TTxControl::BeginTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(result.GetTransaction());
        return std::pair{txSession, *result.GetTransaction()};
    };
    auto checkSchemaInvalidation = [&](auto& transaction) {
        auto& [txSession, tx] = transaction;
        auto result = kikimr.RunCall([&] {
            return txSession.ExecuteQuery("SELECT Key, Value FROM `/Root/TestTable` WHERE Key = 1u;",
                TTxControl::Tx(tx)).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::ABORTED, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Scheme changed for");
        auto commit = kikimr.RunCall([&] { return tx.Commit().ExtractValueSync(); });
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::NOT_FOUND, commit.GetIssues().ToString());
    };
    auto beforeInitiation = openTransaction();

    TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> secondaryScan(runtime);
    TBlockEvents<TEvDataShard::TEvSampleKRequest> vectorScan(runtime);
    TBlockEvents<TEvDataShard::TEvLocalKMeansRequest> localVectorScan(runtime);
    TBlockEvents<TEvDataShard::TEvPrefixKMeansRequest> prefixScan(runtime);
    TBlockEvents<TEvDataShard::TEvBuildFulltextIndexRequest> fulltextScan(runtime);
    TBlockEvents<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction> replacement(runtime, [](const auto& ev) {
        const auto& record = ev->Get()->Record;
        if (!record.TransactionSize()) {
            return false;
        }
        const auto& tx = record.GetTransaction(0);
        return tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpMoveIndex && tx.GetInternal();
    });
    Y_DEFER {
        secondaryScan.Stop().Unblock();
        vectorScan.Stop().Unblock();
        localVectorScan.Stop().Unblock();
        prefixScan.Stop().Unblock();
        fulltextScan.Stop().Unblock();
        replacement.Stop().Unblock();
    };
    auto rebuild = kikimr.RunInThreadPool([&] {
        return db.ExecuteQuery("ALTER TABLE `/Root/TestTable` REBUILD INDEX idx;", TTxControl::NoTx(),
            NoRetryExecuteQuerySettings())
            .ExtractValueSync();
    });
    runtime.WaitFor("replacement index scan", [&] {
        return !secondaryScan.empty() || !vectorScan.empty() || !localVectorScan.empty()
            || !prefixScan.empty() || !fulltextScan.empty() || rebuild.HasValue();
    });
    UNIT_ASSERT_C(!rebuild.HasValue(), rebuild.GetValueSync().GetIssues().ToString());
    checkSchemaInvalidation(beforeInitiation);
    checkTable(initial);
    checkIndex(initial, R"([[1u;["one"]]])");

    auto checkConflictingAlter = [&] {
        for (const TString& sql : {
                TString("ALTER TABLE `/Root/TestTable` ADD COLUMN Extra Uint64;"),
                TString("ALTER TABLE `/Root/TestTable` DROP COLUMN Spare;"),
                TString("ALTER TABLE `/Root/TestTable` DROP INDEX idx;"),
                TString("ALTER TABLE `/Root/TestTable` RENAME INDEX idx TO renamed;")}) {
            ddl(sql, EStatus::OVERLOADED);
        }
        // A conflicting change must not take away the live index or cancel its rebuild.
        UNIT_ASSERT(!rebuild.HasValue());
    };
    checkConflictingAlter();

    const bool writesBlocked = index.Unique && !onlineUnique;
    auto modification = execute(R"(
        INSERT INTO `/Root/TestTable` (Key, Bucket, Text, Value, Embedding, Payload)
            VALUES (5u, 7u, "alpha five", "final-five", "\x08\x01\x02", JsonDocument('{"tag":"alpha"}'));
        UPDATE `/Root/TestTable` SET Text = "alpha changed", Value = "changed" WHERE Key = 1u;
        UPSERT INTO `/Root/TestTable` (Key, Bucket, Value) VALUES (3u, 7u, "final-three");
        DELETE FROM `/Root/TestTable` WHERE Key = 2u;
        UPDATE `/Root/TestTable` SET Text = "beta four", Payload = JsonDocument('{"tag":"beta"}')
            WHERE Key = 4u;
    )", writesBlocked ? EStatus::BAD_REQUEST : EStatus::SUCCESS);
    if (writesBlocked) {
        UNIT_ASSERT_STRING_CONTAINS(modification.GetIssues().ToString(), "under construction");
        checkTable(initial);
    } else {
        const TString duringBuild = R"([[1u;["changed"]];[3u;["final-three"]];[4u;["four"]];[5u;["final-five"]]])";
        checkTable(duringBuild);
        checkIndex(R"([[1u;["changed"]];[3u;["final-three"]];[5u;["final-five"]]])",
            R"([[1u;["changed"]]])", R"([[4u;["four"]]])");

        // Interactive changes stay invisible outside the transaction until commit.
        auto [txSession, tx] = openTransaction();
        auto write = kikimr.RunCall([&] {
            return txSession.ExecuteQuery("UPDATE `/Root/TestTable` SET Value = 'final-one' WHERE Key = 1u;",
                TTxControl::Tx(tx)).ExtractValueSync();
        });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        checkTable(duringBuild);
        checkIndex(R"([[1u;["changed"]];[3u;["final-three"]];[5u;["final-five"]]])",
            R"([[1u;["changed"]]])", R"([[4u;["four"]]])");
        auto ownRead = kikimr.RunCall([&] {
            return txSession.ExecuteQuery("SELECT Value FROM `/Root/TestTable` WHERE Key = 1u;",
                TTxControl::Tx(tx)).ExtractValueSync();
        });
        UNIT_ASSERT_C(ownRead.IsSuccess(), ownRead.GetIssues().ToString());
        CompareYson(R"([[["final-one"]]])", FormatResultSetYson(ownRead.GetResultSet(0)));
        auto commit = kikimr.RunCall([&] { return tx.Commit().ExtractValueSync(); });
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
        checkIndex(R"([[1u;["final-one"]];[3u;["final-three"]];[5u;["final-five"]]])",
            R"([[1u;["final-one"]]])", R"([[4u;["four"]]])");
    }
    if (index.Unique && onlineUnique) {
        // Omitting every unique key must enrich an existing row and insert absent rows
        // with NULL keys. This also exercises the non-streaming zero-constraint path.
        execute(R"(
            UPSERT INTO `/Root/TestTable` (Key, Bucket, Value) VALUES
                (3u, 7u, "final-three"), (6u, 7u, "six"), (7u, 7u, "seven");
        )");
        auto nullKeys = execute(R"(SELECT Key, Value FROM `/Root/TestTable` VIEW idx
            WHERE Text IS NULL ORDER BY Key;)");
        CompareYson(R"([[6u;["six"]];[7u;["seven"]]])", FormatResultSetYson(nullKeys.GetResultSet(0)));
        execute("DELETE FROM `/Root/TestTable` WHERE Key >= 6u;");
        execute(R"(INSERT INTO `/Root/TestTable` (Key, Bucket, Text, Value)
            VALUES (6u, 7u, "alpha four", "reused");)");
        auto reused = execute(R"(SELECT Key, Value FROM `/Root/TestTable` VIEW idx
            WHERE Text = "alpha four";)");
        CompareYson(R"([[6u;["reused"]]])", FormatResultSetYson(reused.GetResultSet(0)));
        execute("DELETE FROM `/Root/TestTable` WHERE Key = 6u;");
        execute(R"(INSERT INTO `/Root/TestTable` (Key, Bucket, Text)
            VALUES (6u, 7u, "beta four");)", EStatus::PRECONDITION_FAILED);
        execute(R"(
            INSERT INTO `/Root/TestTable` (Key, Bucket, Text) VALUES (6u, 7u, "alpha three");
        )", EStatus::PRECONDITION_FAILED);
    }

    secondaryScan.Stop().Unblock();
    vectorScan.Stop().Unblock();
    localVectorScan.Stop().Unblock();
    prefixScan.Stop().Unblock();
    fulltextScan.Stop().Unblock();
    runtime.WaitFor("atomic index replacement", [&] { return !replacement.empty() || rebuild.HasValue(); });
    UNIT_ASSERT_C(!rebuild.HasValue(), rebuild.GetValueSync().GetIssues().ToString());
    checkConflictingAlter();

    // The completed vector build has replayed writes committed while its scan was paused.
    if (index.Vector) {
        const auto& move = replacement.front()->Get()->Record.GetTransaction(0).GetMoveIndex();
        checkVectorPostings(R"([[1u;["final-one"]];[3u;["final-three"]];[4u;["four"]];[5u;["final-five"]]])",
            move.GetSrcPath());
    }
    if (writesBlocked) {
        // The offline unique build is Ready, so it can now accept the deferred writes.
        execute("DELETE FROM `/Root/TestTable` WHERE Key = 2u;");
        execute(R"(
            REPLACE INTO `/Root/TestTable` (Key, Bucket, Text, Value, Embedding, Payload) VALUES
                (1u, 7u, "alpha one", "final-one", "\x01\x01\x02", JsonDocument('{"tag":"alpha"}')),
                (3u, 7u, "alpha three", "final-three", "\x04\x01\x02", JsonDocument('{"tag":"alpha"}')),
                (4u, 7u, "beta four", "final-four", "\x01\x08\x02", JsonDocument('{"tag":"beta"}')),
                (5u, 7u, "alpha five", "final-five", "\x08\x01\x02", JsonDocument('{"tag":"alpha"}'));
        )");
    } else {
        execute("UPDATE `/Root/TestTable` SET Value = 'final-four' WHERE Key = 4u;");
    }
    const TString finalRows = R"([[1u;["final-one"]];[3u;["final-three"]];[4u;["final-four"]];[5u;["final-five"]]])";
    const TString finalMatches = R"([[1u;["final-one"]];[3u;["final-three"]];[5u;["final-five"]]])";
    const TString moved = R"([[4u;["final-four"]]])";
    checkTable(finalRows);
    checkIndex(finalMatches, R"([[1u;["final-one"]]])", moved);

    auto spanningReplacement = openTransaction();
    auto pendingWrite = kikimr.RunCall([&] {
        return spanningReplacement.first.ExecuteQuery(
            "UPDATE `/Root/TestTable` SET Value = 'uncommitted' WHERE Key = 1u;",
            TTxControl::Tx(spanningReplacement.second)).ExtractValueSync();
    });
    UNIT_ASSERT_C(pendingWrite.IsSuccess(), pendingWrite.GetIssues().ToString());
    auto commitAcrossReplacement = openTransaction();
    auto commitOnlyWrite = kikimr.RunCall([&] {
        return commitAcrossReplacement.first.ExecuteQuery(
            "UPDATE `/Root/TestTable` SET Value = 'commit-only' WHERE Key = 3u;",
            TTxControl::Tx(commitAcrossReplacement.second)).ExtractValueSync();
    });
    UNIT_ASSERT_C(commitOnlyWrite.IsSuccess(), commitOnlyWrite.GetIssues().ToString());
    checkTable(finalRows);
    checkIndex(finalMatches, R"([[1u;["final-one"]]])", moved);
    replacement.Stop().Unblock();
    auto rebuilt = runtime.WaitFuture(rebuild);
    UNIT_ASSERT_C(rebuilt.IsSuccess(), rebuilt.GetIssues().ToString());
    // Commit must fail safely even when no further statement is executed after replacement.
    auto commitOnly = kikimr.RunCall([&] { return commitAcrossReplacement.second.Commit().ExtractValueSync(); });
    if (index.Vector && commitOnly.GetStatus() == EStatus::UNAVAILABLE) {
        // A vector transaction may reach a retired implementation tablet during prepare.
        UNIT_ASSERT_STRING_CONTAINS(commitOnly.GetIssues().ToString(), "deliver message to tablet");
        UNIT_ASSERT_STRING_CONTAINS(commitOnly.GetIssues().ToString(), "/Root/TestTable");
    } else {
        UNIT_ASSERT_VALUES_EQUAL_C(commitOnly.GetStatus(), EStatus::ABORTED, commitOnly.GetIssues().ToString());
    }
    checkSchemaInvalidation(spanningReplacement);
    checkTable(finalRows);
    checkIndex(finalMatches, R"([[1u;["final-one"]]])", moved);
    checkVectorPostings(finalRows);
    if (index.Vector) {
        for (const auto& [target, expected] : {
                std::pair{TString(R"(\x04\x01\x02)"), TString(R"([[3u;["final-three"]]])")},
                std::pair{TString(R"(\x01\x08\x02)"), TString(R"([[4u;["final-four"]]])")},
                std::pair{TString(R"(\x08\x01\x02)"), TString(R"([[5u;["final-five"]]])")}}) {
            auto query = index.Read;
            SubstGlobal(query, R"(\x01\x01\x02)", target);
            checkIndexQuery(query, expected);
        }
    }

    // Rollback after replacement must leave both the table and the new index unchanged.
    auto [rollbackSession, rollbackTx] = openTransaction();
    auto uncommitted = kikimr.RunCall([&] {
        return rollbackSession.ExecuteQuery("UPDATE `/Root/TestTable` SET Value = 'rolled-back' WHERE Key = 1u;",
            TTxControl::Tx(rollbackTx)).ExtractValueSync();
    });
    UNIT_ASSERT_C(uncommitted.IsSuccess(), uncommitted.GetIssues().ToString());
    auto rollback = kikimr.RunCall([&] { return rollbackTx.Rollback().ExtractValueSync(); });
    UNIT_ASSERT_C(rollback.IsSuccess(), rollback.GetIssues().ToString());
    checkIndex(finalMatches, R"([[1u;["final-one"]]])", moved);

    execute("UPDATE `/Root/TestTable` SET Value = 'after' WHERE Key = 1u;");
    checkIndex(R"([[1u;["after"]];[3u;["final-three"]];[5u;["final-five"]]])",
        R"([[1u;["after"]]])", moved);
    checkVectorPostings(R"([[1u;["after"]];[3u;["final-three"]];[4u;["final-four"]];[5u;["final-five"]]])");
    if (index.Unique) {
        execute("INSERT INTO `/Root/TestTable` (Key, Bucket, Text) VALUES (6u, 7u, 'alpha three');",
            EStatus::PRECONDITION_FAILED);
    }

    // The rebuild lock must be released: previously rejected ALTERs now succeed.
    ddl("ALTER TABLE `/Root/TestTable` ADD COLUMN Extra Uint64;");
    ddl("ALTER TABLE `/Root/TestTable` DROP COLUMN Spare;");
    ddl("ALTER TABLE `/Root/TestTable` RENAME INDEX idx TO renamed;");
    ddl("ALTER TABLE `/Root/TestTable` REBUILD INDEX renamed;");
    ddl("ALTER TABLE `/Root/TestTable` DROP INDEX renamed;");
}

void TestRebuildEmpty(const TRebuildIndexCase& index, bool compact = false) {
    TKikimrRunner kikimr(RebuildSettings(compact, true, true).SetEnableRebuildGlobalSyncIndexes(true));
    auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });
    auto ddl = [&](const TString& sql) {
        auto result = kikimr.RunCall([&] {
            return db.ExecuteQuery(sql, TTxControl::NoTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
    };
    ddl(R"(CREATE TABLE `/Root/TestTable` (
        Key Uint64 NOT NULL, Bucket Uint64 NOT NULL, Text String, Value String, Payload JsonDocument,
        PRIMARY KEY (Key));)");
    ddl(TStringBuilder() << "ALTER TABLE `/Root/TestTable` ADD INDEX idx " << index.Definition << ";");
    ddl("ALTER TABLE `/Root/TestTable` REBUILD INDEX idx;");
    ddl("ALTER TABLE `/Root/TestTable` REBUILD INDEX idx;");
    auto session = kikimr.RunCall([&] { return db.GetSession().GetValueSync().GetSession(); });
    auto execute = [&](const TString& sql) {
        auto result = kikimr.RunCall([&] {
            return session.ExecuteQuery(sql, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
        return result;
    };
    execute(R"(INSERT INTO `/Root/TestTable` (Key, Bucket, Text, Value, Payload) VALUES
        (1u, 7u, "alpha one", "first", JsonDocument('{"tag":"alpha"}')),
        (2u, 7u, "beta four", "second", JsonDocument('{"tag":"beta"}'));)");
    for (const auto& [query, expected] : {
            std::pair{index.Read, TString(R"([[1u;["first"]]])")},
            std::pair{index.ReadMoved, TString(R"([[2u;["second"]]])")}}) {
        auto result = execute(query);
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)), query);
    }
    if (index.Unique) {
        auto duplicate = kikimr.RunCall([&] {
            return session.ExecuteQuery(R"(INSERT INTO `/Root/TestTable` (Key, Bucket, Text)
                VALUES (3u, 7u, "alpha one");)", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(duplicate.GetStatus(), EStatus::PRECONDITION_FAILED,
            duplicate.GetIssues().ToString());
    }
}

TString FormatPrefixedRelevancePostings(const TResultSet& result) {
    // Overlapping segments, including removal deltas, belong to one (Bucket, token) list.
    TMap<std::pair<ui64, TString>, TVector<std::pair<bool, std::string>>> groups;
    TResultSetParser parser(result);
    while (parser.TryNextRow()) {
        const auto bucket = parser.ColumnParser("Bucket").GetOptionalUint64();
        UNIT_ASSERT(bucket);
        const auto token = parser.ColumnParser("__ydb_token").GetString();
        groups[{*bucket, TString(token)}].emplace_back(
            parser.ColumnParser("__ydb_added").GetBool(), parser.ColumnParser("__ydb_segment").GetString());
    }

    TStringBuilder rows;
    rows << "[";
    bool first = true;
    for (const auto& [key, segments] : groups) {
        NFulltext::TMultiDeltaReader reader;
        reader.Reset(/*withFreq=*/true, /*sign=*/false);
        for (const auto& [added, bytes] : segments) {
            reader.Add(added, TConstArrayRef<ui8>(reinterpret_cast<const ui8*>(bytes.data()), bytes.size()));
        }
        reader.Start();
        ui64 docId = 0;
        ui32 frequency = 0;
        while (reader.ReadPositive(docId, frequency)) {
            if (!first) {
                rows << ";";
            }
            first = false;
            rows << "[" << key.first << "u;\"" << EscapeC(key.second) << "\";"
                << docId << "u;" << frequency << "u]";
        }
    }
    return rows << "]";
}

void TestRepairPostingIndex(NYdb::NTable::EIndexType type, bool compact, bool streamWrite, bool prefixed = false,
        bool overlapCounterSeed = false) {
    const bool json = type == NYdb::NTable::EIndexType::GlobalJson;
    const bool relevance = type == NYdb::NTable::EIndexType::GlobalFulltextRelevance;
    const auto index = json ? JsonIndex() : FulltextIndex(relevance, prefixed);
    auto settings = RebuildSettings(compact, true, streamWrite);
    settings.FeatureFlags.SetEnableFulltextIndexPrefix(prefixed);
    TKikimrRunner kikimr(settings.SetEnableRebuildGlobalSyncIndexes(true));
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });
    auto execute = [&](const TString& query) {
        auto result = kikimr.RunCall([&] {
            return db.ExecuteQuery(query, TTxControl::NoTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
        return result;
    };
    auto read = [&](const TString& query) { return FormatResultSetYson(execute(query).GetResultSet(0)); };
    execute(TStringBuilder() << "CREATE TABLE TestTable (Key Uint64 NOT NULL, Bucket Uint64, Text String, Value String, Payload Json,"
        " INDEX idx " << index.Definition << ", PRIMARY KEY (Key));");
    auto postings = [&] {
        if (prefixed) {
            auto result = execute("SELECT Bucket, __ydb_token, __ydb_added, __ydb_segment FROM `/Root/TestTable/idx/indexImplTable`;");
            return FormatPrefixedRelevancePostings(result.GetResultSet(0));
        }
        return kikimr.RunCall([&] { return FormatFulltextIndex(kikimr, "TestTable/idx", relevance); });
    };
    // Capture the exact final posting lists on a healthy index maintained by ordinary DML.
    execute(R"(INSERT INTO TestTable (Key, Bucket, Text, Value, Payload) VALUES
        (1u, 7u, "beta", "keep", Json('{"tag":"beta"}')), (3u, 7u, NULL, "changed", NULL),
        (4u, 7u, "beta", "new", Json('{"tag":"beta"}'));)");
    const TString postSeedWrite = R"(INSERT INTO TestTable (Key, Bucket, Text, Value, Payload)
        VALUES (5u, 7u, "other", "late", Json('{"tag":"other"}'));)";
    execute(postSeedWrite);
    const TString writerInsert = R"(INSERT INTO TestTable (Key, Bucket, Text, Value, Payload)
        VALUES (8u, 7u, "other other", "writer", Json('{"tag":"other"}'));)";
    const TString writerDelete = "DELETE FROM TestTable WHERE Key = 8u;";
    if (overlapCounterSeed) {
        execute(writerInsert);
    }
    if (prefixed) {
        execute(R"(INSERT INTO TestTable (Key, Bucket, Text, Value) VALUES (6u, 9u, "beta beta", "isolated");)");
    }
    const TString otherBucket = R"(SELECT Key, Value FROM TestTable VIEW idx
        WHERE Bucket = 9u AND FulltextScore(Text, "beta") > 0 ORDER BY Key;)";
    if (prefixed) {
        CompareYson(R"([[6u;["isolated"]]])", read(otherBucket));
    }
    const auto expectedPostings = postings();
    if (prefixed) {
        CompareYsonUnordered(R"([[7u;"beta";1u;1u];[7u;"beta";4u;1u];[7u;"other";5u;1u];[9u;"beta";6u;2u]])",
            expectedPostings);
    }
    const TString scores = TStringBuilder() << R"(SELECT Key, FulltextScore(Text, "beta") FROM TestTable VIEW idx WHERE )"
        << (prefixed ? "Bucket = 7u AND " : "") << R"(FulltextScore(Text, "beta") > 0 ORDER BY Key;)";
    const auto expectedScores = relevance ? read(scores) : TString{};
    const TString statsQuery = prefixed
        ? "SELECT Bucket, __ydb_doc_count, __ydb_sum_doc_length FROM `/Root/TestTable/idx/indexImplStatsTable` ORDER BY Bucket;"
        : "SELECT __ydb_doc_count, __ydb_sum_doc_length FROM `/Root/TestTable/idx/indexImplStatsTable`;";
    const TString docsQuery = "SELECT Key, __ydb_length, Value FROM `/Root/TestTable/idx/indexImplDocsTable` ORDER BY Key;";
    const TString dictQuery = "SELECT __ydb_token, __ydb_freq FROM `/Root/TestTable/idx/indexImplDictTable` ORDER BY __ydb_token;";
    const auto expectedStats = relevance ? read(statsQuery) : TString{};
    const auto expectedDocs = relevance ? read(docsQuery) : TString{};
    const auto expectedDict = relevance && !compact ? read(dictQuery) : TString{};
    if (overlapCounterSeed) {
        execute(writerDelete);
    }
    execute("DELETE FROM TestTable WHERE Key = 5u;");
    execute("DELETE FROM TestTable WHERE Key = 4u;");
    execute(R"(UPDATE TestTable SET Text = "alpha", Payload = Json('{"tag":"alpha"}') WHERE Key = 1u;)");
    execute(R"(UPSERT INTO TestTable (Key, Bucket, Text, Value, Payload) VALUES
        (2u, 7u, "beta", "delete", Json('{"tag":"beta"}')), (3u, 7u, "beta", "update", Json('{"tag":"beta"}'));)");
    const auto stalePostings = postings();

    // Update the base shard directly so the index retains an obsolete posting and lacks its replacement.
    const auto description = DescribeTable(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), "/Root/TestTable");
    const auto& table = description.GetPathDescription().GetTable();
    const auto* column = FindIfPtr(table.GetColumns(), [&](const auto& c) { return c.GetName() == (json ? "Payload" : "Text"); });
    UNIT_ASSERT(column);
    const TString changed = json ? R"({"tag":"beta"})" : "beta";
    UNIT_ASSERT_UNEQUAL(expectedPostings, stalePostings);
    NSchemeShardUT_Private::UploadRow(runtime, description, 0, {table.GetKeyColumnIds(0)}, {column->GetId()},
        {TCell::Make<ui64>(1)}, {TCell(changed.data(), changed.size())});

    const TString base = TStringBuilder() << "SELECT Key, Value FROM TestTable VIEW PRIMARY KEY WHERE "
        << (prefixed ? "Bucket = 7u AND " : "")
        << (json ? R"(JSON_VALUE(Payload, '$.tag' RETURNING Utf8) = "beta"u)" : R"(Text = "beta")") << " ORDER BY Key;";
    CompareYson(R"([[1u;["keep"]];[2u;["delete"]];[3u;["update"]]])", read(base));
    CompareYson(R"([[2u;["delete"]];[3u;["update"]]])", read(index.ReadMoved));
    CompareYsonUnordered(stalePostings, postings());

    TBlockEvents<TEvDataShard::TEvBuildFulltextIndexRequest> scan(runtime);
    TBlockEvents<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction> move(runtime, [](const auto& ev) {
        const auto& record = ev->Get()->Record;
        return record.TransactionSize() && record.GetTransaction(0).GetInternal()
            && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpMoveIndex;
    });
    Y_DEFER {
        scan.Stop().Unblock();
        move.Stop().Unblock();
    };
    auto rebuild = kikimr.RunInThreadPool([&] {
        return db.ExecuteQuery("ALTER TABLE TestTable REBUILD INDEX idx;", TTxControl::NoTx(),
            NoRetryExecuteQuerySettings()).ExtractValueSync();
    });
    runtime.WaitFor("posting scan", [&] { return !scan.empty() || rebuild.HasValue(); });
    UNIT_ASSERT_C(!rebuild.HasValue(), rebuild.GetValueSync().GetIssues().ToString());
    execute(R"(DELETE FROM TestTable WHERE Key = 2u;)");
    execute(R"(UPDATE TestTable SET Text = NULL, Payload = NULL, Value = "changed" WHERE Key = 3u;)");
    execute(R"(INSERT INTO TestTable (Key, Bucket, Text, Value, Payload) VALUES (4u, 7u, "beta", "new", Json('{"tag":"beta"}'));)");

    // Replay each counter seed and retain its payload for a late retry after publication.
    const auto retrySender = runtime.AllocateEdgeActor();
    THashMap<ui64, TVector<NKikimrTxDataShard::TEvUploadRowsRequest>> uploads;
    size_t retried = 0;
    auto retry = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](auto& ev) {
        if (relevance && ev->Sender != retrySender && ev->Get()->Record.HasIndexBuildCounterTableId()) {
            UNIT_ASSERT(!ev->Get()->Record.HasTableId());
            auto copy = MakeHolder<TEvDataShard::TEvUploadRowsRequest>();
            copy->Record = ev->Get()->Record;
            uploads[copy->Record.GetIndexBuildCounterTableId()].push_back(copy->Record);
            runtime.Send(new IEventHandle(ev->GetRecipientRewrite(), retrySender, copy.Release()), 0, true);
            ++retried;
        }
    });
    if (overlapCounterSeed) {
        // The global stats seed contains document count and total length. The dictionary seed has one value.
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> seed(runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.HasIndexBuildCounterTableId() && record.GetRowScheme().ValueColumnIdsSize() == 2;
        });
        Y_DEFER { seed.Stop().Unblock(); };
        scan.Stop().Unblock();
        runtime.WaitFor("global stats seed", [&] { return !seed.empty() || rebuild.HasValue(); });
        UNIT_ASSERT_C(!seed.empty(), rebuild.GetValueSync().GetIssues().ToString());
        const auto statsActor = seed.front()->GetRecipientRewrite();
        const auto seedSender = seed.front()->Sender;
        const auto& baseDescription = description.GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(baseDescription.TablePartitionsSize(), 1);
        const ui64 baseShard = baseDescription.GetTablePartitions(0).GetDatashardId();
        auto committed = std::make_shared<std::atomic<ui32>>(0);
        THashMap<ui64, THashSet<ui64>> prepared;
        auto rememberPrepare = [&](const auto& record) {
            if (committed->load() == 2) {
                prepared[record.GetTxId()].insert(record.GetOrigin());
            }
        };
        auto writes = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED) {
                rememberPrepare(record);
            }
        });
        auto proposals = runtime.AddObserver<TEvDataShard::TEvProposeTransactionResult>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if ((record.GetTxKind() == NKikimrTxDataShard::TX_KIND_DATA
                || record.GetTxKind() == NKikimrTxDataShard::TX_KIND_COMMIT_WRITES)
                && record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED)
            {
                rememberPrepare(record);
            }
        });
        // Only the writer changes the base table. Capture its plan on the stats participant
        // after both shards have returned PREPARED for the same transaction.
        TBlockEvents<TEvTxProcessing::TEvPlanStep> plan(runtime, [&](const auto& ev) {
            if (ev->GetRecipientRewrite() != statsActor || committed->load() != 2) {
                return false;
            }
            const auto& record = ev->Get()->Record;
            for (const auto& tx : record.GetTransactions()) {
                const auto* shards = prepared.FindPtr(tx.GetTxId());
                if (shards && shards->contains(baseShard) && shards->contains(record.GetTabletID())) {
                    return true;
                }
            }
            return false;
        });
        Y_DEFER { plan.Stop().Unblock(); };
        auto writer = kikimr.RunInThreadPool([db, committed, writerInsert, writerDelete]() mutable {
            for (ui32 op = 0; ; ++op) {
                auto send = [&] {
                    return db.ExecuteQuery(op % 2 == 0 ? writerInsert : writerDelete, TTxControl::NoTx(),
                        NoRetryExecuteQuerySettings()).ExtractValueSync();
                };
                auto result = send();
                // A competing snapshot write may invalidate a serializable DML transaction.
                for (ui32 attempt = 0; result.GetStatus() == EStatus::ABORTED && attempt < 4; ++attempt) {
                    result = send();
                }
                if (!result.IsSuccess() || ++*committed == 5) {
                    return result;
                }
            }
        });
        runtime.WaitFor("prepared writer on stats shard", [&] { return !plan.empty() || writer.HasValue(); });
        UNIT_ASSERT_C(!plan.empty(), writer.GetValueSync().GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(committed->load(), 2u);
        const ui64 statsShard = plan.front()->Get()->Record.GetTabletID();
        TBlockEvents<TEvDataShard::TEvUploadRowsResponse> ack(runtime, [&](const auto& ev) {
            return ev->Recipient == seedSender && ev->Get()->Record.GetTabletID() == statsShard;
        });
        Y_DEFER { ack.Stop().Unblock(); };
        const auto monitor = runtime.AllocateEdgeActor();
        auto countUploads = [&] {
            runtime.Send(statsActor, monitor, new TEvTablet::TEvGetCounters(), 0, true);
            const auto response = runtime.GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(monitor);
            const auto& counters = response->Get()->Record.GetTabletCounters().GetAppCounters();
            auto get = [](const auto& values, TStringBuf name) {
                const auto* counter = FindIfPtr(values, [&](const auto& value) { return value.GetName() == name; });
                UNIT_ASSERT_C(counter, name);
                return counter->GetValue();
            };
            const auto& simple = counters.GetSimpleCounters();
            const auto& cumulative = counters.GetCumulativeCounters();
            return get(simple, "DataShard/MediatorStateQueueSize")
                + get(simple, "DataShard/DelayedProposeQueueSize")
                + get(simple, "DataShard/TTxUploadRows/InFly")
                + get(cumulative, "DataShard/TTxUploadRows/RoCompleted")
                + get(cumulative, "DataShard/TTxUploadRows/RwCompleted");
        };
        // The counter request follows the seed in the same mailbox. Completed uploads
        // count even when the mediator holds the reply. Duplicates stay blocked.
        const auto beforeSeed = countUploads();
        seed.Unblock(1);
        UNIT_ASSERT_VALUES_EQUAL(countUploads(), beforeSeed + 1);
        UNIT_ASSERT_VALUES_EQUAL(committed->load(), 2u);
        UNIT_ASSERT(!writer.HasValue());
        plan.Stop().Unblock();
        runtime.WaitFor("stats seed reply", [&] { return !ack.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(ack.front()->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::OK));
        // Keep snapshot finalization behind the writer's remaining transactions.
        const auto written = runtime.WaitFuture(writer);
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(committed->load(), 5u);
        UNIT_ASSERT(!rebuild.HasValue());
        ack.Stop().Unblock();
        seed.Stop().Unblock();
    } else {
        scan.Stop().Unblock();
    }
    runtime.WaitFor("replacement publication", [&] { return !move.empty() || rebuild.HasValue(); });
    UNIT_ASSERT_C(!move.empty(), rebuild.GetValueSync().GetIssues().ToString());
    // Backfill has finished; both indexes still receive DML until the move commits.
    execute(postSeedWrite);
    retry.Remove();
    THashMap<TString, TVector<NKikimrTxDataShard::TEvUploadRowsRequest>> counterUploads;
    if (relevance) {
        const auto& op = move.front()->Get()->Record.GetTransaction(0).GetMoveIndex();
        const TString replacement = TStringBuilder() << op.GetTablePath() << "/" << op.GetSrcPath();
        auto saveUploads = [&](const TString& implTable) {
            const auto description = DescribeTable(&kikimr.GetTestServer(), retrySender, replacement + "/" + implTable);
            const auto* records = uploads.FindPtr(description.GetPathId());
            UNIT_ASSERT_C(records && !records->empty(), implTable);
            counterUploads[implTable] = *records;
        };
        saveUploads("indexImplStatsTable");
        if (!compact) {
            saveUploads("indexImplDictTable");
        }
    }
    move.Stop().Unblock();
    const auto result = runtime.WaitFuture(rebuild);
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    const auto expected = read(base);
    CompareYson(R"([[1u;["keep"]];[4u;["new"]]])", expected);
    CompareYson(expected, read(index.ReadMoved));
    CompareYson("[]", read(index.Read));
    CompareYsonUnordered(expectedPostings, postings());
    if (relevance) {
        UNIT_ASSERT(retried > 0);
        for (size_t i = 0; i < retried; ++i) {
            auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvUploadRowsResponse>(retrySender);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::OK));
        }
        auto checkRelevance = [&] {
            CompareYson(expectedStats, read(statsQuery));
            if (overlapCounterSeed) {
                CompareYson(R"([[8u;["other other"];["writer"]]])",
                    read("SELECT Key, Text, Value FROM TestTable VIEW PRIMARY KEY WHERE Key = 8u;"));
            }
            CompareYson(expectedDocs, read(docsQuery));
            if (!compact) {
                CompareYson(expectedDict, read(dictQuery));
            }
            CompareYson(expectedScores, read(scores));
            if (prefixed) {
                CompareYson(R"([[6u;["isolated"]]])", read(otherBucket));
            }
            CompareYsonUnordered(expectedPostings, postings());
        };
        checkRelevance();

        for (const auto& [implTable, records] : counterUploads) {
            const TString path = "/Root/TestTable/idx/" + implTable;
            const auto description = DescribeTable(&kikimr.GetTestServer(), retrySender, path);
            const auto& table = description.GetPathDescription();
            UNIT_ASSERT_VALUES_EQUAL_C(ui32(table.GetTable().GetPartitionConfig().GetSpecialTableType()),
                ui32(NKikimrSchemeOp::ESpecialTableTypeNone), implTable);
            UNIT_ASSERT_VALUES_EQUAL(table.TablePartitionsSize(), 1);
            const ui64 shard = table.GetTablePartitions(0).GetDatashardId();
            if (implTable == "indexImplStatsTable") {
                const auto oldActor = ResolveTablet(runtime, shard);
                RebootTablet(runtime, shard, retrySender);
                UNIT_ASSERT_UNEQUAL(oldActor, ResolveTablet(runtime, shard));
            }
            for (const auto& record : records) {
                // Model an uploader retry after resolving the published table's new path id and version.
                auto late = MakeHolder<TEvDataShard::TEvUploadRowsRequest>();
                late->Record = record;
                late->Record.SetIndexBuildCounterTableId(description.GetPathId());
                late->Record.SetSchemaVersion(table.GetTable().GetTableSchemaVersion());
                late->Record.ClearCancelDeadlineMs();
                ForwardToTablet(runtime, shard, retrySender, late.Release());
                const auto ack = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvUploadRowsResponse>(retrySender);
                UNIT_ASSERT_VALUES_EQUAL_C(ack->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::OK), implTable);
            }
        }
        checkRelevance();
        execute("ALTER TABLE TestTable REBUILD INDEX idx;");
        checkRelevance();
    }
}

class TFulltextRebuildE2E {
public:
    using TSettings = NYdb::NTable::TFulltextIndexSettings;
    using TTokenizer = TSettings::ETokenizer;

    TFulltextRebuildE2E(bool relevance, bool compact, bool streamWrite = true)
        : Kikimr(RebuildSettings(compact, true, streamWrite).SetEnableRebuildGlobalSyncIndexes(true))
        , Db(Kikimr.RunCall([&] { return Kikimr.GetQueryClient(); }))
        , Session(Kikimr.RunCall([&] { return Db.GetSession().GetValueSync().GetSession(); }))
        , Relevance(relevance)
    {}

    auto Ddl(const TString& sql) {
        auto result = Kikimr.RunCall([&] {
            return Db.ExecuteQuery(sql, TTxControl::NoTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
        return result;
    }

    auto Execute(const TString& sql) {
        auto result = Kikimr.RunCall([&] {
            return Session.ExecuteQuery(sql, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
        return result;
    }

    void Create(bool inlineIndex) {
        const auto definition = TStringBuilder() << "idx GLOBAL USING fulltext_"
            << (Relevance ? "relevance" : "plain") << " ON (Text) COVER (Value) "
            << "WITH (tokenizer=whitespace, use_filter_lowercase=false)";
        Ddl(TStringBuilder() << "CREATE TABLE `/Root/TestTable` ("
            << "Key Uint64 NOT NULL, Text String, Value String, PRIMARY KEY (Key)"
            << (inlineIndex ? TStringBuilder() << ", INDEX " << definition : TString()) << ");");
        Execute(R"(UPSERT INTO `/Root/TestTable` (Key, Text, Value) VALUES
            (1u, "RED-GREEN blue", "one"), (2u, "red green", "two"),
            (3u, "a BLUE violet violet violet", "three");)");
        Execute(R"(UPSERT INTO `/Root/TestTable` (Key, Value) VALUES (4u, "no-text");)");
        if (!inlineIndex) {
            Ddl(TStringBuilder() << "ALTER TABLE `/Root/TestTable` ADD INDEX " << definition << ";");
        }
    }

    TSettings::TAnalyzers CheckSettings(TTokenizer tokenizer, bool lowercase,
        std::optional<std::pair<i32, i32>> length = {})
    {
        auto result = Kikimr.RunCall([&] {
            auto session = Kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            return session.DescribeTable("/Root/TestTable").ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& indexes = result.GetTableDescription().GetIndexDescriptions();
        UNIT_ASSERT_VALUES_EQUAL(indexes.size(), 1u);
        const auto it = std::find_if(indexes.begin(), indexes.end(), [](const auto& index) {
            return index.GetIndexName() == "idx";
        });
        UNIT_ASSERT(it != indexes.end());
        const auto& index = *it;
        UNIT_ASSERT_VALUES_EQUAL(index.GetIndexName(), "idx");
        UNIT_ASSERT_VALUES_EQUAL(index.GetIndexType(), Relevance
            ? NYdb::NTable::EIndexType::GlobalFulltextRelevance : NYdb::NTable::EIndexType::GlobalFulltextPlain);
        UNIT_ASSERT_VALUES_EQUAL(index.GetIndexColumns(), std::vector<std::string>{"Text"});
        UNIT_ASSERT_VALUES_EQUAL(index.GetDataColumns(), std::vector<std::string>{"Value"});
        const auto& settings = std::get<TSettings>(index.GetIndexSettings());
        UNIT_ASSERT_VALUES_EQUAL(settings.Columns.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.Columns[0].Column.value_or(""), "Text");
        UNIT_ASSERT(settings.Columns[0].Analyzers);
        const auto& analyzers = *settings.Columns[0].Analyzers;
        UNIT_ASSERT_VALUES_EQUAL(analyzers.Tokenizer.value_or(TTokenizer::Unspecified), tokenizer);
        UNIT_ASSERT(analyzers.UseFilterLowercase.has_value());
        UNIT_ASSERT_VALUES_EQUAL(*analyzers.UseFilterLowercase, lowercase);
        UNIT_ASSERT_VALUES_EQUAL(analyzers.UseFilterLength.value_or(false), length.has_value());
        if (length) {
            UNIT_ASSERT_VALUES_EQUAL(analyzers.FilterLengthMin.value_or(-1), length->first);
            UNIT_ASSERT_VALUES_EQUAL(analyzers.FilterLengthMax.value_or(-1), length->second);
        } else {
            UNIT_ASSERT(!analyzers.FilterLengthMin);
            UNIT_ASSERT(!analyzers.FilterLengthMax);
        }
        return analyzers;
    }

    void CheckTokens(const TString& expected) {
        auto result = Execute("SELECT DISTINCT __ydb_token FROM `/Root/TestTable/idx/indexImplTable` "
            "ORDER BY __ydb_token;");
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
    }

    TString SearchQuery(TStringBuf text) const {
        return TStringBuilder() << "SELECT Key, Value FROM `/Root/TestTable` VIEW idx WHERE "
            << (Relevance ? "FulltextScore" : "FulltextMatch") << "(Text, \"" << text << "\")"
            << (Relevance ? " > 0" : "") << " ORDER BY Key;";
    }

    void CheckSearch(TStringBuf text, const TString& expected) {
        const auto query = SearchQuery(text);
        auto result = Execute(query);
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)), query);
    }

    void CheckFilteredSearch(TStringBuf text) {
        const auto result = Kikimr.RunCall([&] {
            return Session.ExecuteQuery(SearchQuery(text), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "No search terms were extracted from the query");
    }

    void CheckRanking(TStringBuf text, const TVector<ui64>& expected) {
        if (!Relevance) {
            return;
        }
        auto query = TStringBuilder() << "SELECT Key, FulltextScore(Text, \"" << text << "\") AS Score "
            << "FROM `/Root/TestTable` VIEW idx "
            << "WHERE FulltextScore(Text, \"" << text << "\") > 0 "
            << "ORDER BY Score DESC, Key;";
        auto result = Execute(query);
        TVector<ui64> keys;
        auto parser = result.GetResultSetParser(0);
        while (parser.TryNextRow()) {
            keys.push_back(parser.ColumnParser("Key").GetUint64());
        }
        UNIT_ASSERT_VALUES_EQUAL_C(keys, expected, query);
    }

    void Rebuild(TStringBuf settings = {}) {
        Ddl(TStringBuilder() << "ALTER TABLE `/Root/TestTable` REBUILD INDEX idx"
            << (settings.empty() ? TString() : TStringBuilder() << " WITH (" << settings << ")") << ";");
    }

    void RejectSettings(TStringBuf settings, TStringBuf issue) {
        auto result = Kikimr.RunCall([&] {
            return Db.ExecuteQuery(TStringBuilder() << "ALTER TABLE `/Root/TestTable` REBUILD INDEX idx WITH ("
                << settings << ");", TTxControl::NoTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
        UNIT_ASSERT_C(!result.IsSuccess(), settings);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), issue);
    }

    TKikimrRunner Kikimr;
    TQueryClient Db;
    TSession Session;
    const bool Relevance;
};

void TestFulltextRebuildParameters(bool relevance, bool compact, bool inlineIndex) {
    TFulltextRebuildE2E test(relevance, compact);
    using TTokenizer = TFulltextRebuildE2E::TTokenizer;
    test.Create(inlineIndex);
    test.CheckSettings(TTokenizer::Whitespace, false);
    test.CheckTokens(R"([["BLUE"];["RED-GREEN"];["a"];["blue"];["green"];["red"];["violet"]])");
    test.CheckSearch("green", R"([[2u;["two"]]])");
    test.CheckSearch("BLUE", R"([[3u;["three"]]])");

    // Each partial override must inherit the other analyzer options and the column name.
    test.Rebuild("tokenizer=alphanumeric, parallel=2");
    test.CheckSettings(TTokenizer::Alphanumeric, false);
    test.CheckTokens(R"([["BLUE"];["GREEN"];["RED"];["a"];["blue"];["green"];["red"];["violet"]])");
    test.CheckSearch("GREEN", R"([[1u;["one"]]])");
    test.CheckSearch("green", R"([[2u;["two"]]])");

    test.Execute(R"(UPDATE `/Root/TestTable` SET Value = "changed" WHERE Key = 1u;)");
    test.Rebuild("use_filter_lowercase=true");
    test.CheckSettings(TTokenizer::Alphanumeric, true);
    test.CheckTokens(R"([["a"];["blue"];["green"];["red"];["violet"]])");
    test.CheckSearch("RED", R"([[1u;["changed"]];[2u;["two"]]])");
    test.CheckSearch("blue", R"([[1u;["changed"]];[3u;["three"]]])");
    test.CheckSearch("violet", R"([[3u;["three"]]])");
    test.CheckRanking("blue", {1, 3});

    test.Rebuild("use_filter_length=true, filter_length_min=4, filter_length_max=5");
    test.CheckSettings(TTokenizer::Alphanumeric, true, {{4, 5}});
    test.CheckTokens(R"([["blue"];["green"]])");
    test.CheckFilteredSearch("red");
    test.CheckFilteredSearch("violet");
    test.CheckSearch("green", R"([[1u;["changed"]];[2u;["two"]]])");
    // Removing repeated long terms changes document lengths and reverses the ranking.
    test.CheckRanking("blue", {3, 1});

    test.Rebuild("tokenizer=keyword, filter_length_min=1, filter_length_max=1000");
    test.CheckSettings(TTokenizer::Keyword, true, {{1, 1000}});
    const TString keywordTokens = R"([["a blue violet violet violet"];["red green"];["red-green blue"]])";
    test.CheckTokens(keywordTokens);
    test.CheckSearch("blue", "[]");
    test.CheckSearch("RED-GREEN blue", R"([[1u;["changed"]]])");
    test.CheckSearch("a BLUE violet violet violet", R"([[3u;["three"]]])");

    test.RejectSettings("tokenizer=missing", "Invalid tokenizer: missing");
    test.RejectSettings("use_filter_lowercase=missing", "Invalid use_filter_lowercase: missing");
    test.RejectSettings("clusters=3", "Unknown index setting: clusters");
    test.RejectSettings("filter_length_min=6, filter_length_max=4",
        "filter_length_min: should be less than or equal to filter_length_max");
    test.CheckSettings(TTokenizer::Keyword, true, {{1, 1000}});
    test.CheckTokens(keywordTokens);
    test.CheckSearch("RED-GREEN blue", R"([[1u;["changed"]]])");
    // Repeated rebuilds without WITH preserve the last successful analyzer and release locks.
    test.Rebuild();
    test.CheckSettings(TTokenizer::Keyword, true, {{1, 1000}});
    test.CheckTokens(keywordTokens);
    test.Execute(R"(UPSERT INTO `/Root/TestTable` (Key, Text, Value) VALUES (4u, "Fresh WORD", "after");)");
    test.CheckSearch("fresh word", R"([[4u;["after"]]])");
    test.Rebuild("use_filter_lowercase=false");
    test.CheckSettings(TTokenizer::Keyword, false, {{1, 1000}});
    const TString caseSensitiveTokens = R"([["Fresh WORD"];["RED-GREEN blue"];["a BLUE violet violet violet"];["red green"]])";
    test.CheckTokens(caseSensitiveTokens);
    test.CheckSearch("fresh word", "[]");
    test.CheckSearch("Fresh WORD", R"([[4u;["after"]]])");
    test.Rebuild("parallel=2");
    test.CheckSettings(TTokenizer::Keyword, false, {{1, 1000}});
    test.CheckTokens(caseSensitiveTokens);
    test.CheckSearch("RED-GREEN blue", R"([[1u;["changed"]]])");
}

void TestFulltextRebuildParametersWithWrites(bool relevance, bool compact, bool streamWrite = true) {
    TFulltextRebuildE2E test(relevance, compact, streamWrite);
    using TTokenizer = TFulltextRebuildE2E::TTokenizer;
    test.Create(true);
    test.Execute("DELETE FROM `/Root/TestTable`;");
    test.Execute(R"(UPSERT INTO `/Root/TestTable` (Key, Text, Value) VALUES
        (1u, "OLD-token", "one"), (2u, "KEEP TOKEN", "two"), (3u, "DROP-token", "three");)");
    auto& runtime = *test.Kikimr.GetTestServer().GetRuntime();
    TBlockEvents<TEvDataShard::TEvBuildFulltextIndexRequest> scan(runtime);
    TBlockEvents<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction> replacement(runtime, [](const auto& ev) {
        const auto& record = ev->Get()->Record;
        return record.TransactionSize() && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpMoveIndex
            && record.GetTransaction(0).GetInternal();
    });
    Y_DEFER {
        scan.Stop().Unblock();
        replacement.Stop().Unblock();
    };
    auto rebuild = test.Kikimr.RunInThreadPool([&] {
        return test.Db.ExecuteQuery(R"(ALTER TABLE `/Root/TestTable` REBUILD INDEX idx WITH
            (tokenizer=alphanumeric, use_filter_lowercase=true,
             use_filter_length=true, filter_length_min=4, filter_length_max=5);)",
            TTxControl::NoTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
    });
    runtime.WaitFor("fulltext rebuild filling", [&] { return !scan.empty() || rebuild.HasValue(); });
    UNIT_ASSERT_C(!rebuild.HasValue(), rebuild.GetValueSync().GetIssues().ToString());
    test.CheckSettings(TTokenizer::Whitespace, false);

    test.Execute(R"(UPDATE `/Root/TestTable` SET Text = "NEW-item", Value = "changed" WHERE Key = 1u;)");
    test.Execute("DELETE FROM `/Root/TestTable` WHERE Key = 3u;");
    test.Execute(R"(UPSERT INTO `/Root/TestTable` (Key, Text, Value) VALUES (4u, "FRESH-token", "inserted");)");
    test.Execute(R"(UPDATE `/Root/TestTable` SET Value = "covered" WHERE Key = 2u;)");
    test.CheckSearch("NEW-item", R"([[1u;["changed"]]])");
    test.CheckSearch("TOKEN", R"([[2u;["covered"]]])");
    test.CheckSearch("FRESH-token", R"([[4u;["inserted"]]])");
    test.CheckSearch("DROP-token", "[]");
    test.CheckSearch("item", "[]");
    scan.Stop().Unblock();
    runtime.WaitFor("fulltext replacement", [&] { return !replacement.empty() || rebuild.HasValue(); });
    UNIT_ASSERT_C(!rebuild.HasValue(), rebuild.GetValueSync().GetIssues().ToString());

    // Writes after scanning must also use the shadow index's new analyzer.
    test.Execute(R"(UPDATE `/Root/TestTable` SET Value = "before-swap" WHERE Key = 1u;)");
    test.Execute(R"(UPSERT INTO `/Root/TestTable` (Key, Text, Value) VALUES (5u, "AFTER-scan", "late");)");
    test.CheckSearch("NEW-item", R"([[1u;["before-swap"]]])");
    test.CheckSearch("AFTER-scan", R"([[5u;["late"]]])");
    replacement.Stop().Unblock();
    auto result = test.Kikimr.RunCall([&] { return rebuild.GetValueSync(); });
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    test.CheckSettings(TTokenizer::Alphanumeric, true, {{4, 5}});
    const TString tokens = R"([["after"];["fresh"];["item"];["keep"];["scan"];["token"]])";
    if (!compact) {
        // Compact postings can retain removal segments until a fresh scan rebuilds them.
        test.CheckTokens(tokens);
    }
    test.CheckSearch("TOKEN", R"([[2u;["covered"]];[4u;["inserted"]]])");
    test.CheckSearch("item", R"([[1u;["before-swap"]]])");
    test.CheckSearch("scan", R"([[5u;["late"]]])");
    test.CheckSearch("drop", "[]");

    test.Rebuild();
    test.CheckSettings(TTokenizer::Alphanumeric, true, {{4, 5}});
    test.CheckTokens(tokens);
    test.CheckSearch("item", R"([[1u;["before-swap"]]])");
    test.Execute(R"(UPDATE `/Root/TestTable` SET Text = "POST-write" WHERE Key = 4u;)");
    test.CheckSearch("fresh", "[]");
    test.CheckSearch("token", R"([[2u;["covered"]]])");
    test.CheckSearch("write", R"([[4u;["inserted"]]])");

    test.Rebuild("tokenizer=keyword, filter_length_min=1, filter_length_max=1000");
    test.CheckSettings(TTokenizer::Keyword, true, {{1, 1000}});
    test.CheckTokens(R"([["after-scan"];["keep token"];["new-item"];["post-write"]])");
    test.CheckSearch("POST-write", R"([[4u;["inserted"]]])");
    test.CheckSearch("token", "[]");
    auto rows = test.Execute("SELECT Key, Value FROM `/Root/TestTable` ORDER BY Key;");
    CompareYson(R"([[1u;["before-swap"]];[2u;["covered"]];[4u;["inserted"]];[5u;["late"]]])",
        FormatResultSetYson(rows.GetResultSet(0)));
}

} // namespace

Y_UNIT_TEST_SUITE(KqpRebuildIndex) {
    Y_UNIT_TEST_QUAD(RebuildFeatureFlags, Sync, Vector) {
        auto settings = RebuildSettings(false, true, true).SetEnableHnswIndex(true);
        if (Sync) {
            settings.SetEnableRebuildGlobalSyncIndexes(true);
        }
        if (Vector) {
            settings.SetEnableRebuildIndex(true);
        }
        TKikimrRunner kikimr(settings);
        auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });
        auto ddl = [&](const TString& query) {
            return kikimr.RunCall([&] {
                return db.ExecuteQuery(query, TTxControl::NoTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
            });
        };
        auto testIndex = [&](const TString& name, const TString& definition, bool enabled, const TString& flag) {
            const auto create = ddl(TStringBuilder() << "CREATE TABLE " << name
                << " (Key Uint64 NOT NULL, Text String, Value String, Payload JsonDocument, Embedding String,"
                << " PRIMARY KEY(Key), INDEX idx " << definition << ");");
            UNIT_ASSERT_C(create.IsSuccess(), definition << ": " << create.GetIssues().ToString());
            const auto rebuild = ddl(TStringBuilder() << "ALTER TABLE " << name << " REBUILD INDEX idx;");
            if (flag.empty()) {
                UNIT_ASSERT_C(!rebuild.IsSuccess(), definition);
                UNIT_ASSERT_STRING_CONTAINS(rebuild.GetIssues().ToString(), "REBUILD INDEX is not supported for GLOBAL ASYNC");
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(rebuild.GetStatus(), enabled ? EStatus::SUCCESS : EStatus::PRECONDITION_FAILED,
                    definition << ": " << rebuild.GetIssues().ToString());
                if (!enabled) {
                    UNIT_ASSERT_STRING_CONTAINS(rebuild.GetIssues().ToString(), flag);
                }
            }
        };
        const TString syncFlag = "EnableRebuildGlobalSyncIndexes";
        const TString vectorFlag = "EnableRebuildIndex";
        testIndex("ByText", SecondaryIndex("SYNC").Definition, Sync, syncFlag);
        testIndex("ByUniqueText", SecondaryIndex("UNIQUE").Definition, Sync, syncFlag);
        testIndex("ByTokens", FulltextIndex(false).Definition, Sync, syncFlag);
        testIndex("ByRelevance", FulltextIndex(true).Definition, Sync, syncFlag);
        testIndex("ByJson", JsonIndex().Definition, Sync, syncFlag);
        testIndex("ByVector", VectorIndex(false).Definition, Vector, vectorFlag);
        testIndex("ByHnsw", "GLOBAL USING hnsw ON (Embedding) "
            "WITH (distance=cosine, vector_type=float, vector_dimension=2)", Vector, vectorFlag);
        testIndex("ByAsyncText", SecondaryIndex("ASYNC").Definition, false, {});
    }

    Y_UNIT_TEST(RejectedUniqueRebuildReleasesConstraint) {
        TKikimrRunner kikimr(RebuildSettings(false, true, true).SetEnableRebuildGlobalSyncIndexes(true));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });
        auto run = [&](const TString& query) {
            return kikimr.RunCall([&] {
                return db.ExecuteQuery(query, TTxControl::NoTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
            });
        };
        UNIT_ASSERT_C(run("CREATE TABLE Items (Id Uint64 NOT NULL, Tag Uint64, "
            "INDEX idx GLOBAL UNIQUE ON (Tag), PRIMARY KEY (Id));").IsSuccess(), "create Items");
        UNIT_ASSERT(run("INSERT INTO Items (Id, Tag) VALUES (1, 42);").IsSuccess());
        ui64 rejectedCleanup = 0;
        auto reject = runtime.AddObserver<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (!record.TransactionSize()) {
                return;
            }
            auto& op = *record.MutableTransaction(0);
            if (op.GetInternal() && op.HasMoveIndex()) {
                op.MutableMoveIndex()->SetAllowOverwrite(false);
            } else if (op.GetInternal() && op.HasDropIndex() && (!rejectedCleanup || rejectedCleanup == record.GetTxId())) {
                rejectedCleanup = record.GetTxId();
                op.MutableDropIndex()->SetIndexName("missing");
            }
        });
        auto rebuild = run("ALTER TABLE Items REBUILD INDEX idx;");
        UNIT_ASSERT(!rebuild.IsSuccess());
        UNIT_ASSERT(rejectedCleanup);
        reject.Remove();
        UNIT_ASSERT_VALUES_EQUAL(run("INSERT INTO Items (Id, Tag) VALUES (2, 42);").GetStatus(), EStatus::PRECONDITION_FAILED);
        auto drop = run("ALTER TABLE Items DROP INDEX idx;");
        UNIT_ASSERT_C(drop.IsSuccess(), drop.GetIssues().ToString());
        auto insert = run("INSERT INTO Items (Id, Tag) VALUES (2, 42);");
        UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());
        CompareYson("[[1u];[2u]]", FormatResultSetYson(run("SELECT Id FROM Items ORDER BY Id;").GetResultSet(0)));
    }

    Y_UNIT_TEST_OCTET(RepairInconsistentIndexWithConcurrentWrites, Unique, StreamWrite, UpdateDamagedRows) {
        TKikimrRunner kikimr(RebuildSettings(false, true, StreamWrite).SetEnableRebuildGlobalSyncIndexes(true));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });
        auto execute = [&](const TString& sql) {
            auto result = kikimr.RunCall([&] {
                return db.ExecuteQuery(sql, TTxControl::NoTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
            return result;
        };
        execute("CREATE TABLE Items (Id Uint64 NOT NULL, Tag Uint64 NOT NULL, V Uint64 NOT NULL, PRIMARY KEY (Id));");
        execute("UPSERT INTO Items (Id, Tag, V) VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300), (4, 40, 400);");
        // Damage only the original backfill. Key 1 goes missing, key 99 has no base row,
        // and the correct index key for row 2 carries a stale covered value.
        auto damage = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([](auto& ev) {
            if (!ev->Get()->Record.GetWriteToTableShadow()) {
                return;
            }
            for (auto& row : *ev->Get()->Record.MutableRows()) {
                const TSerializedCellVec key(row.GetKeyColumns());
                UNIT_ASSERT_VALUES_EQUAL(key.GetCells().size(), 2);
                switch (key.GetCells()[1].AsValue<ui64>()) {
                    case 1:
                        row.SetKeyColumns(TSerializedCellVec::Serialize({TCell::Make<ui64>(990), TCell::Make<ui64>(99)}));
                        break;
                    case 2:
                        row.SetValueColumns(TSerializedCellVec::Serialize({TCell::Make<ui64>(999)}));
                        break;
                }
            }
        });
        execute(TStringBuilder() << "ALTER TABLE Items ADD INDEX idx GLOBAL " << (Unique ? "UNIQUE" : "SYNC")
            << " ON (Tag) COVER (V);");
        damage.Remove();

        const TString readBase = "SELECT Id, Tag, V FROM Items VIEW PRIMARY KEY ORDER BY Id, Tag;";
        const TString readImpl = "SELECT Id, Tag, V FROM `/Root/Items/idx/indexImplTable` ORDER BY Id, Tag;";
        const auto read = [&](const TString& query) { return FormatResultSetYson(execute(query).GetResultSet(0)); };
        CompareYson("[[1u;10u;100u];[2u;20u;200u];[3u;30u;300u];[4u;40u;400u]]", read(readBase));
        CompareYson("[[2u;20u;999u];[3u;30u;300u];[4u;40u;400u];[99u;990u;100u]]", read(readImpl));

        const TString showCreate = "SHOW CREATE TABLE Items;";
        const auto originalDdl = read(showCreate);
        UNIT_ASSERT_STRING_CONTAINS(originalDdl, "idx");
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scan(runtime);
        Y_DEFER { scan.Stop().Unblock(); };
        auto rebuild = kikimr.RunInThreadPool([&] {
            return db.ExecuteQuery("ALTER TABLE Items REBUILD INDEX idx;", TTxControl::NoTx(),
                NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
        runtime.WaitFor("replacement scan", [&] { return !scan.empty() || rebuild.HasValue(); });
        UNIT_ASSERT_C(!scan.empty(), rebuild.GetValueSync().GetIssues().ToString());
        const auto ddlDuringRebuild = read(showCreate);
        if (UpdateDamagedRows) {
            execute("UPDATE Items SET Tag = 11, V = 101 WHERE Id = 1;");
            execute("UPDATE Items SET V = 202 WHERE Id = 2;");
        } else {
            execute("UPDATE Items SET Tag = 31, V = 301 WHERE Id = 3;");
        }
        execute("DELETE FROM Items WHERE Id = 4;");
        execute(UpdateDamagedRows
            ? "INSERT INTO Items (Id, Tag, V) VALUES (5, 10, 500);"
            : "INSERT INTO Items (Id, Tag, V) VALUES (5, 50, 500);");
        UNIT_ASSERT(!rebuild.HasValue());
        scan.Stop().Unblock();
        const auto rebuilt = runtime.WaitFuture(rebuild);
        UNIT_ASSERT_C(rebuilt.IsSuccess(), rebuilt.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(ddlDuringRebuild, originalDdl);
        const auto expected = read(readBase);
        CompareYson(UpdateDamagedRows
            ? "[[1u;11u;101u];[2u;20u;202u];[3u;30u;300u];[5u;10u;500u]]"
            : "[[1u;10u;100u];[2u;20u;200u];[3u;31u;301u];[5u;50u;500u]]", expected);
        CompareYson(expected, read(readImpl));
    }

    Y_UNIT_TEST_OCTET(RepairInconsistentFulltextIndexWithConcurrentWrites, Relevance, Compact, StreamWrite) {
        TestRepairPostingIndex(Relevance ? NYdb::NTable::EIndexType::GlobalFulltextRelevance
            : NYdb::NTable::EIndexType::GlobalFulltextPlain, Compact, StreamWrite);
    }

    Y_UNIT_TEST_QUAD(RepairInconsistentJsonIndexWithConcurrentWrites, Compact, StreamWrite) {
        TestRepairPostingIndex(NYdb::NTable::EIndexType::GlobalJson, Compact, StreamWrite);
    }

    Y_UNIT_TEST_QUAD(ConcurrentRelevanceCounterSeedAndDml, Compact, StreamWrite) {
        TestRepairPostingIndex(NYdb::NTable::EIndexType::GlobalFulltextRelevance, Compact, StreamWrite,
            /*prefixed=*/false, /*overlapCounterSeed=*/true);
    }

    Y_UNIT_TEST_TWIN(RepairInconsistentPrefixedRelevanceIndexWithConcurrentWrites, StreamWrite) {
        TestRepairPostingIndex(NYdb::NTable::EIndexType::GlobalFulltextRelevance, true, StreamWrite, true);
    }

    Y_UNIT_TEST_QUAD(FulltextDisablesInheritedFilters, Relevance, Compact) {
        TFulltextRebuildE2E test(Relevance, Compact);
        using TTokenizer = TFulltextRebuildE2E::TTokenizer;
        test.Create(true);
        test.Rebuild("tokenizer=alphanumeric, use_filter_lowercase=true");
        const TString tokens = R"([["a"];["blue"];["green"];["red"];["violet"]])";

        for (const auto& [enable, disable] : {
                std::pair{"use_filter_length=true, filter_length_min=4, filter_length_max=5", "use_filter_length=false"},
                std::pair{"use_filter_ngram=true, filter_ngram_min_length=2, filter_ngram_max_length=3", "use_filter_ngram=false"},
                std::pair{"use_filter_edge_ngram=true, filter_ngram_min_length=2, filter_ngram_max_length=3", "use_filter_edge_ngram=false"},
                std::pair{"use_filter_snowball=true, language=english", "use_filter_snowball=false"}}) {
            test.Rebuild(enable);
            test.Rebuild(disable);
            const auto analyzers = test.CheckSettings(TTokenizer::Alphanumeric, true);
            UNIT_ASSERT(!analyzers.UseFilterNgram.value_or(false));
            UNIT_ASSERT(!analyzers.UseFilterEdgeNgram.value_or(false));
            UNIT_ASSERT(!analyzers.FilterNgramMinLength);
            UNIT_ASSERT(!analyzers.FilterNgramMaxLength);
            UNIT_ASSERT(!analyzers.UseFilterSnowball.value_or(false));
            UNIT_ASSERT(!analyzers.UseFilterSuperLemmer.value_or(false));
            UNIT_ASSERT(!analyzers.Language);
            test.CheckTokens(tokens);
            test.CheckSearch("RED", R"([[1u;["one"]];[2u;["two"]]])");
        }

        // Shared options must survive switching to the other filter that uses them.
        test.Rebuild("use_filter_ngram=true, filter_ngram_min_length=2, filter_ngram_max_length=3");
        test.Rebuild("use_filter_ngram=false, use_filter_edge_ngram=true");
        auto analyzers = test.CheckSettings(TTokenizer::Alphanumeric, true);
        UNIT_ASSERT(!analyzers.UseFilterNgram.value_or(false));
        UNIT_ASSERT(analyzers.UseFilterEdgeNgram.value_or(false));
        UNIT_ASSERT_VALUES_EQUAL(analyzers.FilterNgramMinLength.value_or(-1), 2);
        UNIT_ASSERT_VALUES_EQUAL(analyzers.FilterNgramMaxLength.value_or(-1), 3);
        test.Rebuild("use_filter_ngram=true, use_filter_edge_ngram=false");
        test.Rebuild("use_filter_ngram=false");

        // Only inherited options may be discarded; explicit contradictions remain errors.
        test.Rebuild("use_filter_length=true, filter_length_min=4, filter_length_max=5");
        test.RejectSettings("filter_length_min=4, use_filter_length=false",
            "use_filter_length should be set with filter_length_min");
        test.RejectSettings("use_filter_length=false, filter_length_max=5",
            "use_filter_length should be set with filter_length_max");
        test.Rebuild("use_filter_length=false");
        test.RejectSettings("use_filter_ngram=false, filter_ngram_min_length=2",
            "use_filter_ngram or use_filter_edge_ngram should be set with filter_ngram_min_length");
        test.RejectSettings("filter_ngram_max_length=3, use_filter_edge_ngram=false",
            "use_filter_ngram or use_filter_edge_ngram should be set with filter_ngram_max_length");
        test.RejectSettings("use_filter_snowball=false, language=english",
            "language setting is only supported with use_filter_snowball or use_filter_superlemmer");
        test.Rebuild();
        test.CheckTokens(tokens);
        test.CheckSearch("RED", R"([[1u;["one"]];[2u;["two"]]])");

        // The open-source SuperLemmer stub cannot tokenize rows; test its settings on an empty table.
        test.Execute("DELETE FROM `/Root/TestTable`;");
        test.Rebuild("use_filter_snowball=true, language=english");
        test.Rebuild("use_filter_snowball=false, use_filter_superlemmer=true");
        analyzers = test.CheckSettings(TTokenizer::Alphanumeric, true);
        UNIT_ASSERT(!analyzers.UseFilterSnowball.value_or(false));
        UNIT_ASSERT(analyzers.UseFilterSuperLemmer.value_or(false));
        UNIT_ASSERT_VALUES_EQUAL(analyzers.Language.value_or(""), "english");
        test.Rebuild("use_filter_snowball=true, use_filter_superlemmer=false");
        analyzers = test.CheckSettings(TTokenizer::Alphanumeric, true);
        UNIT_ASSERT(analyzers.UseFilterSnowball.value_or(false));
        UNIT_ASSERT(!analyzers.UseFilterSuperLemmer.value_or(false));
        UNIT_ASSERT_VALUES_EQUAL(analyzers.Language.value_or(""), "english");
        test.Rebuild("use_filter_snowball=false, use_filter_superlemmer=true");
        test.Rebuild("use_filter_superlemmer=false");
        analyzers = test.CheckSettings(TTokenizer::Alphanumeric, true);
        UNIT_ASSERT(!analyzers.UseFilterSuperLemmer.value_or(false));
        UNIT_ASSERT(!analyzers.Language);
    }

    Y_UNIT_TEST_QUAD(FulltextPlainParametersEndToEnd, InlineIndex, Compact) {
        TestFulltextRebuildParameters(false, Compact, InlineIndex);
    }

    Y_UNIT_TEST_QUAD(FulltextRelevanceParametersEndToEnd, InlineIndex, Compact) {
        TestFulltextRebuildParameters(true, Compact, InlineIndex);
    }

    Y_UNIT_TEST(RelevanceRebuildAfterPostingScanRestart) {
        TFulltextRebuildE2E test(true, false);
        test.Create(true);
        test.Rebuild();

        const TString stats = "SELECT __ydb_doc_count, __ydb_sum_doc_length "
            "FROM `/Root/TestTable/idx/indexImplStatsTable`;";
        const TString scores = R"(SELECT Key, FulltextScore(Text, "violet")
            FROM TestTable VIEW idx WHERE FulltextScore(Text, "violet") > 0 ORDER BY Key;)";
        auto read = [&](const TString& query) {
            return FormatResultSetYson(test.Execute(query).GetResultSet(0));
        };
        const auto expectedStats = read(stats);
        const auto expectedScores = read(scores);

        auto& runtime = *test.Kikimr.GetTestServer().GetRuntime();
        std::optional<ui64> firstRound;
        bool restarted = false;
        auto requests = runtime.AddObserver<TEvDataShard::TEvBuildFulltextIndexRequest>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            record.MutableScanSettings()->SetMaxBatchRows(1);
            if (!firstRound) {
                firstRound = record.GetSeqNoRound();
            } else if (record.GetSeqNoRound() != *firstRound) {
                restarted = true;
            }
        });
        bool checkpoint = false;
        auto progress = runtime.AddObserver<TEvDataShard::TEvBuildFulltextIndexResponse>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS && record.HasLastKeyAck()) {
                checkpoint = true;
            }
        });
        TBlockEvents<TEvDataShard::TEvBuildFulltextIndexResponse> done(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return firstRound && record.GetRequestSeqNoRound() == *firstRound
                && record.GetStatus() == NKikimrIndexBuilder::DONE;
        });

        auto rebuild = test.Kikimr.RunInThreadPool([&] {
            return test.Db.ExecuteQuery("ALTER TABLE TestTable REBUILD INDEX idx;", TTxControl::NoTx(),
                NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
        runtime.WaitFor("posting scan checkpoint and blocked completion", [&] {
            return (checkpoint && !done.empty()) || rebuild.HasValue();
        });
        UNIT_ASSERT(checkpoint && !done.empty());
        const auto shard = done.front()->Get()->Record.GetTabletId();
        RebootTablet(runtime, shard, runtime.AllocateEdgeActor());
        const auto result = runtime.WaitFuture(rebuild);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(restarted);
        CompareYson(expectedStats, read(stats));
        CompareYson(expectedScores, read(scores));
    }

    Y_UNIT_TEST_TWIN(RelevanceRebuildKeepsDeletesThroughCompaction, Compact) {
        TFulltextRebuildE2E test(true, Compact);
        test.Create(true);
        auto& server = test.Kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        const TString docsPath = "/Root/TestTable/idx/indexImplDocsTable";
        auto keepsEraseMarkers = [&](const TString& path) {
            const auto description = DescribeTable(&server, sender, path);
            UNIT_ASSERT_VALUES_EQUAL(description.GetStatus(), NKikimrScheme::StatusSuccess);
            return description.GetPathDescription().GetTable().GetPartitionConfig().GetCompactionPolicy().GetKeepEraseMarkers();
        };
        UNIT_ASSERT(!keepsEraseMarkers(docsPath));

        TBlockEvents<TEvDataShard::TEvBuildFulltextIndexRequest> scan(runtime);
        Y_DEFER { scan.Stop().Unblock(); };
        auto rebuild = test.Kikimr.RunInThreadPool([&] {
            return test.Db.ExecuteQuery("ALTER TABLE TestTable REBUILD INDEX idx;", TTxControl::NoTx(),
                NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
        runtime.WaitFor("rebuild posting scan", [&] { return !scan.empty() || rebuild.HasValue(); });
        UNIT_ASSERT_C(!scan.empty(), rebuild.GetValueSync().GetIssues().ToString());

        test.Execute("DELETE FROM TestTable WHERE Key = 2u;");
        const auto description = DescribeTable(&server, sender, scan.front()->Get()->Record.GetDocsTableName());
        UNIT_ASSERT_VALUES_EQUAL(description.GetStatus(), NKikimrScheme::StatusSuccess);
        const auto& docs = description.GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(docs.TablePartitionsSize(), 1);
        const auto& path = docs.GetSelf();
        auto compact = MakeHolder<TEvDataShard::TEvCompactTable>(TPathId(path.GetSchemeshardId(), path.GetPathId()));
        compact->Record.SetCompactSinglePartedShards(true);
        runtime.SendToPipe(docs.GetTablePartitions(0).GetDatashardId(), sender, compact.Release());
        auto compacted = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvCompactTableResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(compacted->Get()->Record.GetStatus(),
            NKikimrTxDataShard::TEvCompactTableResult::OK, compacted->Get()->Record.DebugString());

        scan.Stop().Unblock();
        const auto result = runtime.WaitFuture(rebuild);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto rows = test.Execute("SELECT Key FROM `" + docsPath + "` WHERE Key <= 3u ORDER BY Key;");
        CompareYson("[[1u];[3u]]", FormatResultSetYson(rows.GetResultSet(0)));
        UNIT_ASSERT(!keepsEraseMarkers(docsPath));
    }

    Y_UNIT_TEST_QUAD(FulltextParametersWithConcurrentWrites, Relevance, Compact) {
        TestFulltextRebuildParametersWithWrites(Relevance, Compact);
    }

    Y_UNIT_TEST_QUAD(FulltextParametersWithConcurrentWritesWithoutStreaming, Relevance, Compact) {
        TestFulltextRebuildParametersWithWrites(Relevance, Compact, false);
    }

    Y_UNIT_TEST_TWIN(SyncConcurrentOperations, StreamWrite) {
        TestRebuildConcurrency(SecondaryIndex("SYNC"), false, true, StreamWrite);
    }

    Y_UNIT_TEST_QUAD(UniqueConcurrentOperations, OnlineUnique, StreamWrite) {
        TestRebuildConcurrency(SecondaryIndex("UNIQUE"), false, OnlineUnique, StreamWrite);
    }

    Y_UNIT_TEST_TWIN(VectorConcurrentOperations, Prefixed) {
        TestRebuildConcurrency(VectorIndex(Prefixed));
    }

    Y_UNIT_TEST_QUAD(FulltextConcurrentOperations, Relevance, Compact) {
        TestRebuildConcurrency(FulltextIndex(Relevance), Compact);
    }

    Y_UNIT_TEST_TWIN(JsonConcurrentOperations, Compact) {
        TestRebuildConcurrency(JsonIndex(), Compact);
    }

    Y_UNIT_TEST(EmptySyncFirstWrite) {
        TestRebuildEmpty(SecondaryIndex("SYNC"));
    }

    Y_UNIT_TEST(EmptyUniqueFirstWrite) {
        TestRebuildEmpty(SecondaryIndex("UNIQUE"));
    }

    Y_UNIT_TEST_QUAD(EmptyFulltextFirstWrite, Relevance, Compact) {
        TestRebuildEmpty(FulltextIndex(Relevance), Compact);
    }

    Y_UNIT_TEST_TWIN(EmptyJsonFirstWrite, Compact) {
        TestRebuildEmpty(JsonIndex(), Compact);
    }
}

} // namespace NKikimr::NKqp
