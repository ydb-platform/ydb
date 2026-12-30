#include "digest_test_common.h"

#include <ydb/core/base/request_types.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/testlib/actors/block_events.h>

#include <ydb/public/api/protos/ydb_query_stats.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/services/workload_manager/events.h>

#include <openssl/sha.h>
#include <util/digest/city.h>
#include <util/generic/algorithm.h>
#include <util/string/hex.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYdb;
using namespace NYdb::NTable;
using namespace NDigestTest;
namespace NDigest = NYql::NDigest;

void AddPickle(NDigest::TState& state, TStringBuf pickle) {
    switch (state.GetAlgorithm()) {
        case NDigest::EAlgorithm::CityHash64:
            state.AddHash(NDigest::TWords{CityHash64(pickle.data(), pickle.size())});
            break;
        case NDigest::EAlgorithm::CityHash128: {
            const auto hash = CityHash128(pickle.data(), pickle.size());
            state.AddHash(NDigest::TWords{hash.first, hash.second});
            break;
        }
        case NDigest::EAlgorithm::Sha256: {
            unsigned char hash[SHA256_DIGEST_LENGTH];
            SHA256(reinterpret_cast<const unsigned char*>(pickle.data()), pickle.size(), hash);
            state.AddHash(TStringBuf(reinterpret_cast<const char*>(hash), sizeof(hash)));
            break;
        }
    }
}

NDigest::TState ExpectedDigest(NDigest::EAlgorithm algorithm, bool range = false) {
    NDigest::TState state(algorithm);
    // Fixed StablePickle(TableRow()) outputs for the three fixture rows.
    if (!range) {
        AddPickle(state, HexDecode("0d0002066f6e65"));
    }
    AddPickle(state, HexDecode("07020116"));
    if (!range) {
        AddPickle(state, HexDecode("08000000002a0a7468726565"));
    }
    return state;
}

void PrepareTables(TSession& session) {
    auto result = session.ExecuteSchemeQuery(R"(
        CREATE TABLE digest_a (key Uint64 NOT NULL, value Utf8, PRIMARY KEY (key))
            WITH (PARTITION_AT_KEYS = (10, 20));
        CREATE TABLE digest_b (value Utf8, key Uint64 NOT NULL, PRIMARY KEY (key));
        CREATE TABLE digest_empty (key Uint64 NOT NULL, value Utf8, PRIMARY KEY (key));
    )").GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    auto data = session.ExecuteDataQuery(R"(
        UPSERT INTO digest_a (key, value) VALUES (1, "one"u), (11, NULL), (21, "three"u);
        UPSERT INTO digest_b (value, key) VALUES ("three"u, 21), (NULL, 11), ("one"u, 1);
    )", TTxControl::BeginTx().CommitTx()).GetValueSync();
    UNIT_ASSERT_C(data.IsSuccess(), data.GetIssues().ToString());
}

TString DigestExpression(TStringBuf row, TStringBuf algorithm) {
    return TStringBuilder() << "AGGREGATE_BY(" << row << ", $DigestFactory(\"" << algorithm << "\"))";
}

TDataQueryResult QueryDigest(TSession& session, TStringBuf table, TStringBuf algorithm, TStringBuf where = {}) {
    auto result = session.ExecuteDataQuery(
        TStringBuilder() << DigestFactorySql()
                         << "SELECT " << DigestExpression("TableRow()", algorithm)
                         << " AS digest FROM " << table << " " << where << ";",
        TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    return result;
}

TString ChecksumStatement(TStringBuf table, TStringBuf algorithm = {}) {
    TStringBuilder query;
    query << "CHECKSUM TABLE " << table;
    if (algorithm) {
        query << " WITH (ALGORITHM = \"" << algorithm << "\")";
    }
    return query << ";";
}

TDataQueryResult QueryChecksum(TSession& session, TStringBuf table,
                               TStringBuf algorithm = {},
                               TStringBuf prefix = {}) {
    auto result =
        session
            .ExecuteDataQuery(
                TStringBuilder() << prefix << ChecksumStatement(table, algorithm),
                TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx())
            .GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
    return result;
}

} // namespace

Y_UNIT_TEST_SUITE(Digest) {
    Y_UNIT_TEST(AlgorithmsPartitionsAndRanges) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        for (auto algorithm : {NDigest::EAlgorithm::CityHash64, NDigest::EAlgorithm::CityHash128, NDigest::EAlgorithm::Sha256}) {
            const auto name = NDigest::GetAlgorithmName(algorithm);
            const auto expected = ExpectedDigest(algorithm);
            for (TStringBuf table : {"digest_a", "digest_b"}) {
                const auto result = QueryDigest(session, table, name);
                AssertDigest(ReadDigest(result.GetResultSet(0)), expected);
            }
            const auto range = QueryDigest(session, "digest_a", name, "WHERE key >= 10 AND key < 20");
            AssertDigest(ReadDigest(range.GetResultSet(0)), ExpectedDigest(algorithm, true));
            const auto empty = QueryDigest(session, "digest_empty", name);
            AssertDigest(ReadDigest(empty.GetResultSet(0)), NDigest::TState(algorithm));
            const auto filtered = QueryDigest(session, "digest_a", name, "WHERE key < 0");
            AssertDigest(ReadDigest(filtered.GetResultSet(0)), NDigest::TState(algorithm));
        }
    }

    Y_UNIT_TEST(GroupedDigestsKeepIndependentStates) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        // Independent StablePickle(AsStruct(x AS x)) fixtures for x = 1, 11, 21.
        const TStringBuf pickles[] = {"0302", "0316", "032a"};
        for (auto algorithm : {NDigest::EAlgorithm::CityHash64, NDigest::EAlgorithm::CityHash128, NDigest::EAlgorithm::Sha256}) {
            for (bool constant : {false, true}) {
                const auto expression = DigestExpression(
                    constant ? "AsStruct(1ul AS x)" : "AsStruct(x AS x)", NDigest::GetAlgorithmName(algorithm));
                const TString query = TStringBuilder()
                                      << DigestFactorySql()
                                      << "$rows = (SELECT key AS x FROM digest_a);\n"
                                      << "SELECT g, COUNT(*) AS n, " << expression
                                      << " AS digest FROM $rows GROUP BY x > 1ul AS g;";
                const auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                TResultSetParser rows(result.GetResultSet(0));
                size_t groups = 0;
                while (rows.TryNextRow()) {
                    const bool group = rows.ColumnParser("g").GetBool();
                    UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("n").GetUint64(), group ? 2 : 1);
                    NDigest::TState expected(algorithm);
                    for (size_t i = 0; i < 3; ++i) {
                        if ((i > 0) == group) {
                            AddPickle(expected, HexDecode(pickles[constant ? 0 : i]));
                        }
                    }
                    AssertDigest(ReadDigest(rows.ColumnParser("digest")), expected);
                    ++groups;
                }
                UNIT_ASSERT_VALUES_EQUAL(groups, 2);
            }
        }
    }

    Y_UNIT_TEST(EmptyInputStillValidatesAlgorithm) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        const auto result = session.ExecuteDataQuery(
            TStringBuilder() << DigestFactorySql()
                             << "SELECT AGGREGATE_BY(TableRow(), $DigestFactory(\"Sha512\")) FROM digest_empty;",
            TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT(!result.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unsupported Digest algorithm");
    }

    Y_UNIT_TEST(SnapshotRemainsStableAcrossWrites) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        const TString query = TStringBuilder() << DigestFactorySql()
                                              << "SELECT AGGREGATE_BY(TableRow(), $DigestFactory(\"Sha256\")) FROM digest_a;";
        auto first = session.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SnapshotRO())).GetValueSync();
        UNIT_ASSERT_C(first.IsSuccess(), first.GetIssues().ToString());
        const auto transaction = first.GetTransaction();
        UNIT_ASSERT(transaction);
        auto write = session.ExecuteDataQuery(
            "UPSERT INTO digest_a (key, value) VALUES (1, \"changed\"u);", TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        auto second = session.ExecuteDataQuery(query, TTxControl::Tx(*transaction).CommitTx()).GetValueSync();
        UNIT_ASSERT_C(second.IsSuccess(), second.GetIssues().ToString());
        AssertDigest(ReadDigest(first.GetResultSet(0)), ExpectedDigest(NDigest::EAlgorithm::Sha256));
        AssertDigest(ReadDigest(second.GetResultSet(0)), ExpectedDigest(NDigest::EAlgorithm::Sha256));
        const auto latest = QueryDigest(session, "digest_a", "Sha256");
        UNIT_ASSERT(ReadDigest(latest.GetResultSet(0)).Hash != ReadDigest(first.GetResultSet(0)).Hash);
    }

    Y_UNIT_TEST(ChecksumFeatureFlagCheckedAtExecution) {
        TKikimrRunner kikimr(TKikimrSettings().SetWithSampleTables(false));
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        auto client = kikimr.GetQueryClient();
        auto& appData = kikimr.GetTestServer().GetRuntime()->GetAppData();
        NKikimrConfig::TFeatureFlags flags = appData.FeatureFlags;

        const TString aggregate = TStringBuilder() << DigestFactorySql() << "SELECT "
            << DigestExpression("TableRow()", "CityHash64") << " FROM digest_a;";
        for (const auto& query : {ChecksumStatement("digest_a"), aggregate}) {
            const auto queryResult = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(queryResult.GetStatus(), EStatus::PRECONDITION_FAILED, queryResult.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(queryResult.GetIssues().ToString(), "CHECKSUM TABLE is disabled");

            const auto prepare = session.PrepareDataQuery(query).GetValueSync();
            UNIT_ASSERT_C(prepare.IsSuccess(), prepare.GetIssues().ToString());
            auto prepared = prepare.GetQuery();

            flags.SetEnableChecksumTable(true);
            appData.UpdateRuntimeFlags(flags);
            const auto enabled = prepared.Execute(TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(enabled.IsSuccess(), enabled.GetIssues().ToString());

            auto enabledScan = tableClient.StreamExecuteScanQuery(query).GetValueSync();
            CompareYson(FormatResultSetYson(enabled.GetResultSet(0)), StreamResultToYson(enabledScan));

            flags.SetEnableChecksumTable(false);
            appData.UpdateRuntimeFlags(flags);
            const auto disabled = prepared.Execute(TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(disabled.GetStatus(), EStatus::PRECONDITION_FAILED, disabled.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(disabled.GetIssues().ToString(), "CHECKSUM TABLE is disabled");

            auto disabledScan = tableClient.StreamExecuteScanQuery(query).GetValueSync();
            StreamResultToYson(disabledScan, false, EStatus::PRECONDITION_FAILED, "CHECKSUM TABLE is disabled");
        }

        auto scan = tableClient.StreamExecuteScanQuery("SELECT COUNT(*) FROM digest_a;").GetValueSync();
        CompareYson("[[3u]]", StreamResultToYson(scan));

        const auto scalar = session.ExecuteDataQuery("SELECT Digest::CityHash(StablePickle(TableRow())) FROM digest_a;",
            TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(scalar.IsSuccess(), scalar.GetIssues().ToString());
    }

    Y_UNIT_TEST(CommandAlgorithmsPartitionsAndEmptyTables) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session =
            kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);

        const auto defaultResult = QueryChecksum(session, "digest_a");
        AssertDigest(ReadChecksum(defaultResult.GetResultSet(0)),
                     ExpectedDigest(NDigest::EAlgorithm::CityHash64));
        for (auto algorithm :
             {NDigest::EAlgorithm::CityHash64, NDigest::EAlgorithm::CityHash128,
              NDigest::EAlgorithm::Sha256}) {
            const auto name = NDigest::GetAlgorithmName(algorithm);
            for (TStringBuf table : {"digest_a", "digest_b"}) {
                const auto result = QueryChecksum(session, table, name);
                AssertDigest(ReadChecksum(result.GetResultSet(0)),
                             ExpectedDigest(algorithm));
            }
            const auto empty = QueryChecksum(session, "digest_empty", name);
            AssertDigest(ReadChecksum(empty.GetResultSet(0)),
                         NDigest::TState(algorithm));
        }
    }

    Y_UNIT_TEST(CanonicalizationIsTypeDirectedInPhysicalPlan) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        const auto schema = session.ExecuteSchemeQuery(R"(
            CREATE TABLE digest_json_doc (
                key Uint64 NOT NULL, doc JsonDocument, PRIMARY KEY (key)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
        const auto data = session.ExecuteDataQuery(R"(
            UPSERT INTO digest_json_doc (key, doc)
            VALUES (1, JsonDocument('[1,"alpha",2,"beta"]')), (2, NULL);
        )", TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(data.IsSuccess(), data.GetIssues().ToString());

        for (auto algorithm : {NDigest::EAlgorithm::CityHash64, NDigest::EAlgorithm::CityHash128, NDigest::EAlgorithm::Sha256}) {
            const auto name = NDigest::GetAlgorithmName(algorithm);
            auto direct = [&](TStringBuf row, TStringBuf table) -> TString {
                return TStringBuilder() << DigestFactorySql() << "SELECT "
                                        << DigestExpression(row, name) << " FROM " << table << ";";
            };
            const TVector<std::pair<TString, bool>> cases = {
                {ChecksumStatement("digest_a", name), false},
                {direct("TableRow()", "digest_a"), false},
                {direct("AsStruct(AsList(value) AS `JsonDocument`)", "digest_a"), false},
                {ChecksumStatement("digest_json_doc", name), true},
                {direct("AsStruct(AsList(doc) AS nested)", "digest_json_doc"), true},
            };
            for (const auto& [query, needsCanonicalization] : cases) {
                const auto result = session.ExplainDataQuery(query).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                const auto& ast = result.GetAst();
                UNIT_ASSERT(!ast.empty());
                UNIT_ASSERT_STRING_CONTAINS(ast, "DigestAggregate.AggregateAddValue");
                UNIT_ASSERT_VALUES_EQUAL_C(
                    ast.find("DigestAggregate.Canonicalize") != std::string::npos,
                    needsCanonicalization, TStringBuilder() << query << "\n" << ast);
            }
        }
    }

    Y_UNIT_TEST(CommandResolvesTablePaths) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session =
            kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        const auto expected = ExpectedDigest(NDigest::EAlgorithm::CityHash64);
        for (TStringBuf table : {"`/Root/digest_a`", "db.digest_a"}) {
            const auto result = QueryChecksum(session, table);
            AssertDigest(ReadChecksum(result.GetResultSet(0)), expected);
        }
        const auto use = QueryChecksum(session, "digest_a", {}, "USE db;\n");
        AssertDigest(ReadChecksum(use.GetResultSet(0)), expected);
        const auto bound = QueryChecksum(session, "$table", {}, "$table = 'digest_a';\n");
        AssertDigest(ReadChecksum(bound.GetResultSet(0)), expected);

        auto directory =
            kikimr.GetSchemeClient().MakeDirectory("/Root/checksum").GetValueSync();
        UNIT_ASSERT_C(directory.IsSuccess(), directory.GetIssues().ToString());
        auto schema = session
                          .ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/checksum/select` (
                key Uint64 NOT NULL, value Utf8, PRIMARY KEY (key)
            );
        )")
                          .GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
        auto data = session
                        .ExecuteDataQuery(R"(
            UPSERT INTO `/Root/checksum/select` (key, value)
            VALUES (1, "one"u), (11, NULL), (21, "three"u);
        )", TTxControl::BeginTx().CommitTx())
                        .GetValueSync();
        UNIT_ASSERT_C(data.IsSuccess(), data.GetIssues().ToString());
        const auto prefixed =
            QueryChecksum(session, "`select`", {},
                          "PRAGMA TablePathPrefix(\"/Root/checksum\");\n");
        AssertDigest(ReadChecksum(prefixed.GetResultSet(0)), expected);
        const auto absolute =
            QueryChecksum(session, "`/Root/checksum/select`");
        AssertDigest(ReadChecksum(absolute.GetResultSet(0)), expected);

        const auto missing = session
                                 .ExecuteDataQuery("CHECKSUM TABLE missing_digest;",
                                                   TTxControl::BeginTx().CommitTx())
                                 .GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(missing.GetStatus(), EStatus::SCHEME_ERROR,
                                   missing.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(missing.GetIssues().ToString(),
                                    "missing_digest");
    }

    Y_UNIT_TEST(CommandValidatesAlgorithmOnEmptyInput) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session =
            kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        for (TStringBuf table : {"digest_a", "digest_empty"}) {
            for (TStringBuf algorithm : {"Sha512", "sha256", ""}) {
                const auto result = session.ExecuteDataQuery(
                    TStringBuilder() << "CHECKSUM TABLE " << table
                                     << " WITH (ALGORITHM = \"" << algorithm << "\");",
                    TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT(!result.IsSuccess());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                    TStringBuilder() << "Unsupported CHECKSUM TABLE algorithm: " << algorithm);
            }
        }
    }

    Y_UNIT_TEST(CommandQueryService) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session =
            kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        auto client = kikimr.GetQueryClient();
        for (auto algorithm :
             {NDigest::EAlgorithm::CityHash64, NDigest::EAlgorithm::CityHash128,
              NDigest::EAlgorithm::Sha256}) {
            const auto result =
                client
                    .ExecuteQuery(
                        ChecksumStatement("digest_a",
                                          NDigest::GetAlgorithmName(algorithm)),
                        NYdb::NQuery::TTxControl::BeginTx(
                            NYdb::NQuery::TTxSettings::SnapshotRO())
                            .CommitTx())
                    .GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
            AssertDigest(ReadChecksum(result.GetResultSet(0)),
                         ExpectedDigest(algorithm));
        }
        const auto batch =
            client
                .ExecuteQuery(
                    "CHECKSUM TABLE digest_a; CHECKSUM TABLE digest_empty;",
                    NYdb::NQuery::TTxControl::BeginTx().CommitTx())
                .GetValueSync();
        UNIT_ASSERT_C(batch.IsSuccess(), batch.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(batch.GetResultSets().size(), 2);
        AssertDigest(ReadChecksum(batch.GetResultSet(0)),
                     ExpectedDigest(NDigest::EAlgorithm::CityHash64));
        AssertDigest(ReadChecksum(batch.GetResultSet(1)),
                     NDigest::TState(NDigest::EAlgorithm::CityHash64));
    }

    Y_UNIT_TEST(CommandResultRowsLimitDoesNotLimitInput) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        auto client = kikimr.GetQueryClient();
        const TStringBuf prefix = "PRAGMA ResultRowsLimit = \"1\";\n";

        for (auto algorithm : {NDigest::EAlgorithm::CityHash64, NDigest::EAlgorithm::CityHash128, NDigest::EAlgorithm::Sha256}) {
            const auto name = NDigest::GetAlgorithmName(algorithm);
            for (TStringBuf table : {"digest_a", "digest_b", "digest_empty"}) {
                const auto expected = table == "digest_empty" ? NDigest::TState(algorithm) : ExpectedDigest(algorithm);
                const auto dataResult = QueryChecksum(session, table, name, prefix);
                AssertDigest(ReadChecksum(dataResult.GetResultSet(0)), expected);

                const auto queryResult = client.ExecuteQuery(
                    TStringBuilder() << prefix << ChecksumStatement(table, name),
                    NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SnapshotRO()).CommitTx())
                    .GetValueSync();
                UNIT_ASSERT_C(queryResult.IsSuccess(), queryResult.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(queryResult.GetResultSets().size(), 1);
                AssertDigest(ReadChecksum(queryResult.GetResultSet(0)), expected);
            }
        }
    }

    Y_UNIT_TEST(CommandIgnoresSystemColumns) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session =
            kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        for (TStringBuf prefix : {
                 "",
                 "PRAGMA EnableSystemColumns = \"false\";\n",
                 "PRAGMA kikimr.EnableSystemColumns = \"true\";\n"}) {
            for (auto algorithm :
                 {NDigest::EAlgorithm::CityHash64, NDigest::EAlgorithm::CityHash128,
                  NDigest::EAlgorithm::Sha256}) {
                for (TStringBuf table : {"digest_a", "digest_b"}) {
                    const auto result =
                        QueryChecksum(session, table, NDigest::GetAlgorithmName(algorithm), prefix);
                    AssertDigest(ReadChecksum(result.GetResultSet(0)),
                                 ExpectedDigest(algorithm));
                }
            }
        }
    }

    Y_UNIT_TEST(CommandIgnoresExtraSystemColumnPrefixesExceptRowId) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        const auto status = kikimr.GetTestClient().CreateTable("/Root", R"(
            Name: "digest_extra_system_columns"
            Columns { Name: "key" Type: "Uint64" NotNull: true }
            Columns { Name: "value" Type: "Utf8" }
            Columns { Name: "__ydb_row_id" Type: "Uint64" }
            Columns { Name: "__ydb_offset" Type: "Uint64" NotNull: true }
            Columns { Name: "__ydb_row_id_extra" Type: "Uint64" NotNull: true }
            KeyColumnNames: ["key"]
            SystemColumnNamesAllowed: true
        )");
        UNIT_ASSERT_VALUES_EQUAL(status, NMsgBusProxy::MSTATUS_OK);
        const auto data = session.ExecuteDataQuery(R"(
            UPSERT INTO digest_extra_system_columns (key, value, __ydb_offset, __ydb_row_id_extra)
            SELECT key, value, 42ul, 99ul FROM digest_a;
        )", TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(data.IsSuccess(), data.GetIssues().ToString());
        const auto visible = session.ExecuteDataQuery("SELECT * FROM digest_extra_system_columns;",
            TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(visible.IsSuccess(), visible.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(visible.GetResultSet(0).ColumnsCount(), 2);
        for (auto algorithm : {NDigest::EAlgorithm::CityHash64, NDigest::EAlgorithm::CityHash128, NDigest::EAlgorithm::Sha256}) {
            const auto name = NDigest::GetAlgorithmName(algorithm);
            const TString query =
                TStringBuilder()
                << DigestFactorySql()
                << "SELECT "
                << DigestExpression(
                       "AsStruct(key AS key, value AS value, __ydb_row_id AS __ydb_row_id)", name)
                << " AS digest FROM digest_extra_system_columns;";
            const auto expected =
                session
                    .ExecuteDataQuery(
                        query, TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx())
                    .GetValueSync();
            UNIT_ASSERT_C(expected.IsSuccess(), expected.GetIssues().ToString());
            const auto result = QueryChecksum(session, "digest_extra_system_columns", name);
            const auto actual = ReadChecksum(result.GetResultSet(0));
            const auto expectedDigest = ReadDigest(expected.GetResultSet(0));
            UNIT_ASSERT_VALUES_EQUAL(actual.Version, expectedDigest.Version);
            UNIT_ASSERT_VALUES_EQUAL(actual.Algorithm, expectedDigest.Algorithm);
            UNIT_ASSERT_VALUES_EQUAL(actual.Count, expectedDigest.Count);
            UNIT_ASSERT_VALUES_EQUAL(actual.Hash, expectedDigest.Hash);
        }
    }

    Y_UNIT_TEST(PublicationIsCheckedAtExecution) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        const TString sql = "CHECKSUM TABLE digest_a WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))";
        const auto explain = session.ExplainDataQuery(sql).GetValueSync();
        UNIT_ASSERT_C(explain.IsSuccess(), explain.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(explain.GetPlan(), "PublishChecksum");
        auto prepared = session.PrepareDataQuery(sql).GetValueSync();
        UNIT_ASSERT_C(prepared.IsSuccess(), prepared.GetIssues().ToString());
        auto result = prepared.GetQuery().Execute(TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "CDC checksums are disabled");
        auto ordinary =
            session.ExecuteDataQuery("CHECKSUM TABLE digest_a WITH (ALGORITHM = 'Sha256')", TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(ordinary.IsSuccess(), ordinary.GetIssues().ToString());
        AssertDigest(ReadChecksum(ordinary.GetResultSet(0)), ExpectedDigest(NDigest::EAlgorithm::Sha256));

        auto& appData = kikimr.GetTestServer().GetRuntime()->GetAppData();
        NKikimrConfig::TFeatureFlags flags = appData.FeatureFlags;
        flags.SetEnableAsyncReplicationChecksumCheck(true);
        flags.SetEnableChecksumTable(false);
        appData.UpdateRuntimeFlags(flags);
        auto disabled = prepared.GetQuery().Execute(TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(disabled.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED);
        UNIT_ASSERT_STRING_CONTAINS(disabled.GetIssues().ToString(), "CHECKSUM TABLE is disabled");
    }

    Y_UNIT_TEST(PublicationRejectsReadOnlyTransactions) {
        auto settings = ChecksumTableSettings();
        settings.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto schema = session
                                .ExecuteSchemeQuery(R"(
            CREATE TABLE digest_a (key Uint64 NOT NULL, PRIMARY KEY (key));
            ALTER TABLE digest_a ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES');
        )")
                                .GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());

        const TString sql = "CHECKSUM TABLE digest_a WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))";
        auto prepared = session.PrepareDataQuery(sql).GetValueSync();
        UNIT_ASSERT_C(prepared.IsSuccess(), prepared.GetIssues().ToString());
        for (const auto& mode : { TTxSettings::SnapshotRO(), TTxSettings::StaleRO(), TTxSettings::OnlineRO(),
                 TTxSettings::OnlineRO(TTxOnlineSettings().AllowInconsistentReads(true)) }) {
            const auto result = prepared.GetQuery().Execute(TTxControl::BeginTx(mode).CommitTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "read-only transaction");
        }

        NTopic::TTopicClient topics(kikimr.GetDriver());
        const auto feed = topics.DescribeTopic("/Root/digest_a/feed", NTopic::TDescribeTopicSettings().IncludeStats(true)).GetValueSync();
        UNIT_ASSERT_C(feed.IsSuccess(), feed.GetIssues().ToString());
        const auto& partitions = feed.GetTopicDescription().GetPartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
        const auto& stats = partitions.front().GetPartitionStats();
        UNIT_ASSERT(stats);
        UNIT_ASSERT_VALUES_EQUAL(stats->GetEndOffset(), 0);
    }

    Y_UNIT_TEST(PublicationScanInheritsAdmittedPool) {
        auto settings = ChecksumTableSettings();
        settings.SetUseRealThreads(false).SetNodeCount(2);
        settings.FeatureFlags.SetEnableResourcePools(true);
        settings.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.RunCall([&] {
            return kikimr.GetQueryClient();
        });
        const auto setup = kikimr.RunCall([&] {
            return client
                .ExecuteQuery(R"(
                CREATE TABLE digest_a (key Uint64 NOT NULL, PRIMARY KEY (key)) WITH (PARTITION_AT_KEYS = (10, 20));
                ALTER TABLE digest_a ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES');
                CREATE RESOURCE POOL checksum_pool WITH (CONCURRENT_QUERY_LIMIT = 1, TOTAL_CPU_LIMIT_PERCENT_PER_NODE = 25);
            )", NQuery::TTxControl::NoTx())
                .GetValueSync();
        });
        UNIT_ASSERT_C(setup.IsSuccess(), setup.GetIssues().ToString());

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        ui32 admissions = 0;
        auto admissionObserver = runtime.AddObserver<NWorkloadManager::TEvContinueRequest>([&](auto& ev) {
            if (ev->Get()->PoolId == "checksum_pool") {
                ++admissions;
            }
        });
        ui32 scanTasks = 0;
        auto taskObserver = runtime.AddObserver<TEvKqpNode::TEvStartKqpTasksRequest>([&](auto& ev) {
            const auto& tasks = ev->Get()->Record;
            if (tasks.GetUseBatchPool()) {
                ++scanTasks;
                UNIT_ASSERT_VALUES_EQUAL(tasks.GetPoolId(), "checksum_pool");
                UNIT_ASSERT_VALUES_EQUAL(tasks.GetPoolMaxCpuShare(), 0.25);
            }
        });

        const auto result = kikimr.RunCall([&] {
            return client
                .ExecuteQuery("CHECKSUM TABLE digest_a WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))", NQuery::TTxControl::BeginTx().CommitTx(),
                    NQuery::TExecuteQuerySettings().ResourcePool("checksum_pool").ClientTimeout(TDuration::Seconds(30)))
                .GetValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(admissions, 1);
        UNIT_ASSERT_GT(scanTasks, 0);
    }

    Y_UNIT_TEST_TWIN(PublicationCancellationAbortsRunningScan, CancelAfter) {
        auto settings = ChecksumTableSettings();
        settings.SetUseRealThreads(false).SetNodeCount(2);
        settings.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.RunCall([&] {
            return kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        });
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto setup = runtime.WaitFuture(session.ExecuteSchemeQuery(R"(
            CREATE TABLE digest_a (key Uint64 NOT NULL, PRIMARY KEY (key)) WITH (PARTITION_AT_KEYS = (10, 20));
            ALTER TABLE digest_a ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES');
        )"));
        UNIT_ASSERT_C(setup.IsSuccess(), setup.GetIssues().ToString());

        const auto cancelAfter = TDuration::Seconds(10);
        TActorId scanSession;
        auto scan = runtime.AddObserver<TEvKqp::TEvQueryRequest>([&](auto& ev) {
            if (ev->Get()->IsInternalCall() && ev->Get()->GetRequestType() == NRequestTypes::ChecksumTable && ev->Get()->GetSessionId()) {
                scanSession = ev->GetRecipientRewrite();
                if (CancelAfter) {
                    UNIT_ASSERT(ev->Get()->GetOperationTimeout() > cancelAfter);
                }
            }
        });
        TBlockEvents<TEvKqpNode::TEvStartKqpTasksRequest> tasks(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetUseBatchPool();
        });
        TExecDataQuerySettings querySettings;
        if (CancelAfter) {
            querySettings.CancelAfter(cancelAfter).OperationTimeout(TDuration::Minutes(1));
        }
        auto query = session.ExecuteDataQuery("CHECKSUM TABLE digest_a WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))",
            TTxControl::BeginTx().CommitTx(), querySettings);
        runtime.WaitFor("checksum scan tasks", [&] {
            return scanSession && !tasks.empty();
        }, TDuration::Seconds(10));

        bool aborted = false;
        auto abort = runtime.AddObserver<TEvKqp::TEvAbortExecution>([&](auto& ev) {
            aborted |= ev->Sender == scanSession;
        });
        TAsyncStatus close;
        if (CancelAfter) {
            runtime.SimulateSleep(cancelAfter);
        } else {
            close = session.Close();
        }
        runtime.WaitFor("inner session aborting its scan", [&] {
            return aborted;
        }, TDuration::Seconds(10));
        tasks.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(runtime.WaitFuture(query).GetStatus(), EStatus::CANCELLED);
        if (!CancelAfter) {
            const auto closed = runtime.WaitFuture(close);
            UNIT_ASSERT_C(closed.IsSuccess(), closed.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(PublicationReportsSourceScanStatsAndRu) {
        auto settings = ChecksumTableSettings();
        settings.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        const auto populate = session
                                  .ExecuteDataQuery(R"(
            UPSERT INTO digest_a SELECT key FROM AS_TABLE(ListMap(ListFromRange(0ul, 512ul), ($k) -> (AsStruct($k AS key))));
        )", TTxControl::BeginTx().CommitTx())
                                  .GetValueSync();
        UNIT_ASSERT_C(populate.IsSuccess(), populate.GetIssues().ToString());
        const auto feed =
            session.ExecuteSchemeQuery("ALTER TABLE digest_a ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES')").GetValueSync();
        UNIT_ASSERT_C(feed.IsSuccess(), feed.GetIssues().ToString());

        const TString local = "CHECKSUM TABLE digest_a";
        const TString publish = local + " WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))";
        const auto execute = [&](const TString& sql, ECollectQueryStatsMode mode) {
            auto result = session
                              .ExecuteDataQuery(
                                  sql, TTxControl::BeginTx().CommitTx(), TExecDataQuerySettings().CollectQueryStats(mode).ReportCostInfo(true))
                              .GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_GE(result.GetConsumedRu(), 512);
            return result;
        };
        const auto reads = [](const TDataQueryResult& result) {
            UNIT_ASSERT(result.GetStats());
            const auto& stats = TProtoAccessor::GetProto(*result.GetStats());
            ui64 rows = 0;
            ui64 bytes = 0;
            for (const auto& phase : stats.query_phases()) {
                for (const auto& table : phase.table_access()) {
                    if (table.name() == "/Root/digest_a") {
                        rows += table.reads().rows();
                        bytes += table.reads().bytes();
                    }
                }
            }
            return std::pair(rows, bytes);
        };
        const auto expected = reads(execute(local, ECollectQueryStatsMode::Basic));
        UNIT_ASSERT_VALUES_EQUAL(expected.first, 512);
        UNIT_ASSERT_GT(expected.second, 0);
        const auto basic = execute(publish, ECollectQueryStatsMode::Basic);
        UNIT_ASSERT_VALUES_EQUAL(reads(basic), expected);
        UNIT_ASSERT(TProtoAccessor::GetProto(*basic.GetStats()).query_plan().empty());
        for (auto mode : { ECollectQueryStatsMode::Full, ECollectQueryStatsMode::Profile }) {
            const auto result = execute(publish, mode);
            UNIT_ASSERT_VALUES_EQUAL(reads(result), expected);
            const auto& text = TProtoAccessor::GetProto(*result.GetStats()).query_plan();
            NJson::TJsonValue plan;
            UNIT_ASSERT_C(NJson::ReadJsonTree(text, &plan), text);
            UNIT_ASSERT_STRING_CONTAINS(text, "digest_a");
            UNIT_ASSERT_C(!FindPlanNodes(plan, "Stats.Tasks").empty(), text);
            if (mode == ECollectQueryStatsMode::Profile) {
                UNIT_ASSERT_C(!FindPlanNodes(plan, "Nodes.[0].FinishedTasks").empty(), text);
            }
        }
        UNIT_ASSERT(!execute(publish, ECollectQueryStatsMode::None).GetStats());
    }

    Y_UNIT_TEST(PublicationReportsSourceScanOnceToSysView) {
        auto settings = ChecksumTableSettings();
        settings.SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.RunCall([&] {
            auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            PrepareTables(session);
            return session;
        });
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto feed = runtime.WaitFuture(session.ExecuteSchemeQuery(
            "ALTER TABLE digest_a ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES')"));
        UNIT_ASSERT_C(feed.IsSuccess(), feed.GetIssues().ToString());

        TVector<TString> reportedQueries;
        auto observer = runtime.AddObserver<NSysView::TEvSysView::TEvCollectQueryStats>([&](auto& ev) {
            const auto& stats = ev->Get()->QueryStats;
            if (TStringBuf(stats.GetQueryText()).StartsWith("CHECKSUM TABLE")) {
                UNIT_ASSERT_VALUES_EQUAL(stats.GetStats().GetReadRows(), 3);
                UNIT_ASSERT_GT(stats.GetRequestUnits(), 0);
                reportedQueries.emplace_back(stats.GetQueryText());
            }
        });
        const TVector<TString> queries = {
            "CHECKSUM TABLE digest_a",
            "CHECKSUM TABLE digest_a WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))",
        };
        for (const auto& sql : queries) {
            const auto result = runtime.WaitFuture(session.ExecuteDataQuery(sql, TTxControl::BeginTx().CommitTx()));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        runtime.WaitFor("published checksum query stats", [&] {
            return IsIn(reportedQueries, queries.back());
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(reportedQueries, queries);
    }

    Y_UNIT_TEST(PublicationReturnsPreparedAndStreamedResults) {
        auto settings = ChecksumTableSettings();
        settings.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetTableClient();
        auto session = client.CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        const auto feed =
            session.ExecuteSchemeQuery("ALTER TABLE digest_a ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES')").GetValueSync();
        UNIT_ASSERT_C(feed.IsSuccess(), feed.GetIssues().ToString());

        const TString sql = "CHECKSUM TABLE digest_a WITH (ALGORITHM = 'Sha256', PUBLISH_TO_CHANGEFEEDS = ('feed'))";
        auto prepared = session.PrepareDataQuery(sql).GetValueSync();
        UNIT_ASSERT_C(prepared.IsSuccess(), prepared.GetIssues().ToString());
        auto result = prepared.GetQuery().Execute(TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        AssertDigest(ReadChecksum(result.GetResultSet(0)), ExpectedDigest(NDigest::EAlgorithm::Sha256));
        auto scan = client.StreamExecuteScanQuery(sql).GetValueSync();
        CompareYson(FormatResultSetYson(result.GetResultSet(0)), StreamResultToYson(scan));
    }

    Y_UNIT_TEST(CommandIncludesTransactionLocalWrites) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        auto write = session.ExecuteDataQuery("UPSERT INTO digest_a (key, value) VALUES (5, 'local'u)", TTxControl::BeginTx()).GetValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        auto read = session.ExecuteDataQuery("CHECKSUM TABLE digest_a", TTxControl::Tx(*write.GetTransaction()).CommitTx()).GetValueSync();
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadChecksum(read.GetResultSet(0)).Count, 4);
    }

    Y_UNIT_TEST(CommandSnapshotRemainsStableAcrossWrites) {
        TKikimrRunner kikimr(ChecksumTableSettings());
        auto session =
            kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        const auto query = ChecksumStatement("digest_a", "Sha256");
        const auto first =
            session
                .ExecuteDataQuery(query,
                                  TTxControl::BeginTx(TTxSettings::SnapshotRO()))
                .GetValueSync();
        UNIT_ASSERT_C(first.IsSuccess(), first.GetIssues().ToString());
        const auto transaction = first.GetTransaction();
        UNIT_ASSERT(transaction);
        const auto write =
            session
                .ExecuteDataQuery(
                    "UPSERT INTO digest_a (key, value) VALUES (1, \"changed\"u);",
                    TTxControl::BeginTx().CommitTx())
                .GetValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto second =
            session.ExecuteDataQuery(query, TTxControl::Tx(*transaction).CommitTx())
                .GetValueSync();
        UNIT_ASSERT_C(second.IsSuccess(), second.GetIssues().ToString());
        AssertDigest(ReadChecksum(first.GetResultSet(0)),
                     ExpectedDigest(NDigest::EAlgorithm::Sha256));
        AssertDigest(ReadChecksum(second.GetResultSet(0)),
                     ExpectedDigest(NDigest::EAlgorithm::Sha256));
        const auto latest = QueryChecksum(session, "digest_a", "Sha256");
        UNIT_ASSERT(ReadChecksum(latest.GetResultSet(0)).Hash !=
                    ReadChecksum(first.GetResultSet(0)).Hash);
    }

    Y_UNIT_TEST(CommandRequiresTableReadPermission) {
        auto settings = ChecksumTableSettings().SetAuthToken("root@builtin");
        settings.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        TKikimrRunner kikimr(settings);
        auto session =
            kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        PrepareTables(session);
        auto feed =
            session.ExecuteSchemeQuery("ALTER TABLE digest_a ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES')").GetValueSync();
        UNIT_ASSERT_C(feed.IsSuccess(), feed.GetIssues().ToString());
        const TString subject = "checksum_reader@builtin";
        const auto connect =
            kikimr.GetSchemeClient()
                .ModifyPermissions(
                    "/Root",
                    NYdb::NScheme::TModifyPermissionsSettings().AddGrantPermissions(
                        NYdb::NScheme::TPermissions(subject,
                                                    {"ydb.database.connect"})))
                .GetValueSync();
        UNIT_ASSERT_C(connect.IsSuccess(), connect.GetIssues().ToString());
        WaitForProxy(kikimr, subject);
        auto client = kikimr.GetTableClient(
            NYdb::NTable::TClientSettings().AuthToken(subject));
        const auto created = client.CreateSession().GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto reader = created.GetSession();

        for (const TString& query :
             {"SELECT * FROM digest_a;", "CHECKSUM TABLE digest_a;"}) {
            const auto denied =
                reader.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx())
                    .GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(denied.GetStatus(), EStatus::SCHEME_ERROR,
                                       denied.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(denied.GetIssues().ToString(),
                                        "access permissions");
        }

        const auto granted =
            kikimr.GetSchemeClient()
                .ModifyPermissions(
                    "/Root/digest_a",
                    NYdb::NScheme::TModifyPermissionsSettings().AddGrantPermissions(
                        NYdb::NScheme::TPermissions(subject, {"ydb.generic.read"})))
                .GetValueSync();
        UNIT_ASSERT_C(granted.IsSuccess(), granted.GetIssues().ToString());
        Tests::TClient::RefreshPathCache(kikimr.GetTestServer().GetRuntime(),
                                         "/Root/digest_a");
        const auto allowed = QueryChecksum(reader, "digest_a");
        AssertDigest(ReadChecksum(allowed.GetResultSet(0)), ExpectedDigest(NDigest::EAlgorithm::CityHash64));

        const TString publish = "CHECKSUM TABLE digest_a WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))";
        const auto denied = reader.ExecuteDataQuery(publish, TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(denied.GetStatus() == EStatus::UNAUTHORIZED || denied.GetStatus() == EStatus::SCHEME_ERROR, denied.GetIssues().ToString());
        const auto published = kikimr.GetQueryClient().ExecuteQuery(publish, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(published.IsSuccess(), published.GetIssues().ToString());
        AssertDigest(ReadChecksum(published.GetResultSet(0)), ExpectedDigest(NDigest::EAlgorithm::CityHash64));
    }
} // Y_UNIT_TEST_SUITE(Digest)

} // namespace NKikimr::NKqp
