#include "dataset.h"

#include <ydb/public/api/protos/ydb_formats.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/value/value.h>

namespace NKikimr::NKqp::NNullablePk {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

const TString AllKeyValue = "SELECT a, b, v FROM $T ORDER BY a, b;";

struct TKeyValueRow {
    std::optional<i64> A;
    std::optional<i64> B;
    std::optional<i32> V;
};

// BulkUpsert of rows given as YDB values, into every table of the twins.
void BulkUpsert(TTwinTables& test, const TTwins& twins, const std::vector<TKeyValueRow>& rows) {
    auto client = test.GetKikimr().GetTableClient();
    for (const TString& path : twins.All()) {
        TValueBuilder builder;
        builder.BeginList();
        for (const TKeyValueRow& row : rows) {
            builder.AddListItem()
                .BeginStruct()
                .AddMember("a").OptionalInt64(row.A)
                .AddMember("b").OptionalInt64(row.B)
                .AddMember("v").OptionalInt32(row.V)
                .EndStruct();
        }
        builder.EndList();
        const auto result = client.BulkUpsert(path, builder.Build()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), path << ": " << result.GetIssues().ToString());
    }
}

// The portions of the column tables intersect by now, so the forced compaction has to merge them.
void CompactAndCheckMerged(TTwinTables& test, const TTwins& twins) {
    std::vector<ui64> before;
    for (const TString& path : twins.Column) {
        before.push_back(test.CountPortions(path));
    }
    test.Compact(twins);
    for (size_t i = 0; i < twins.Column.size(); ++i) {
        UNIT_ASSERT_LT_C(test.CountPortions(twins.Column[i]), before[i], twins.Column[i]);
    }
}

// Two interactive transactions read the row with a NULL key cell and then both write it. The first commit wins,
// the second one must be refused.
void CheckWriteConflict(TTwinTables& test, const TString& path) {
    const TString table = "`" + path + "`";
    auto first = test.GetClient().GetSession().GetValueSync().GetSession();
    auto second = test.GetClient().GetSession().GetValueSync().GetSession();
    const TString read = "SELECT v FROM " + table + " WHERE a IS NULL AND b = 1;";

    auto firstRead = first.ExecuteQuery(read, TTxControl::BeginTx(TTxSettings::SerializableRW())).GetValueSync();
    UNIT_ASSERT_C(firstRead.IsSuccess(), path << ": " << firstRead.GetIssues().ToString());
    auto secondRead = second.ExecuteQuery(read, TTxControl::BeginTx(TTxSettings::SerializableRW())).GetValueSync();
    UNIT_ASSERT_C(secondRead.IsSuccess(), path << ": " << secondRead.GetIssues().ToString());
    UNIT_ASSERT(firstRead.GetTransaction());
    UNIT_ASSERT(secondRead.GetTransaction());

    const auto firstWrite = first.ExecuteQuery("UPSERT INTO " + table + " (a, b, v) VALUES (NULL, 1, 10);",
                                     TTxControl::Tx(*firstRead.GetTransaction()).CommitTx())
                                .GetValueSync();
    UNIT_ASSERT_C(firstWrite.IsSuccess(), path << ": " << firstWrite.GetIssues().ToString());
    const auto secondWrite = second.ExecuteQuery("UPSERT INTO " + table + " (a, b, v) VALUES (NULL, 1, 20);",
                                       TTxControl::Tx(*secondRead.GetTransaction()).CommitTx())
                                 .GetValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(secondWrite.GetStatus(), EStatus::ABORTED, path << ": " << secondWrite.GetIssues().ToString());
    CompareYson("[[[10]]]", test.Select(read), path);
}

// A transaction sees its own uncommitted row with a NULL key cell, nobody else does, and a rollback leaves no trace.
void CheckUncommittedRow(TTwinTables& test, const TString& path) {
    const TString table = "`" + path + "`";
    auto session = test.GetClient().GetSession().GetValueSync().GetSession();
    const TString read = "SELECT b, v FROM " + table + " WHERE a IS NULL ORDER BY b;";
    const TString before = test.Select(read);

    auto written = session.ExecuteQuery("UPSERT INTO " + table + " (a, b, v) VALUES (NULL, 2, 2), (NULL, NULL, 3);",
                              TTxControl::BeginTx(TTxSettings::SerializableRW()))
                       .GetValueSync();
    UNIT_ASSERT_C(written.IsSuccess(), path << ": " << written.GetIssues().ToString());
    auto tx = written.GetTransaction();
    UNIT_ASSERT(tx);

    CompareYson(before, test.Select(read), path + ": an uncommitted row is visible to another transaction");
    const auto own = session.ExecuteQuery(read, TTxControl::Tx(*tx)).GetValueSync();
    UNIT_ASSERT_C(own.IsSuccess(), path << ": " << own.GetIssues().ToString());
    CompareYson("[[#;[3]];[[1];[10]];[[2];[2]]]", FormatResultSetYson(own.GetResultSet(0)), path + ": own writes");

    const auto rollback = tx->Rollback().GetValueSync();
    UNIT_ASSERT_C(rollback.IsSuccess(), path << ": " << rollback.GetIssues().ToString());
    CompareYson(before, test.Select(read), path + ": after the rollback");
}

// A serializable transaction reads a key range under the NULL prefix that holds no rows. If another transaction
// commits a row into that range, the first one has seen a state that no longer exists and must not commit. A row
// committed outside the range does not disturb it.
void CheckPhantom(TTwinTables& test, const TString& path, const bool intoRange) {
    const TString table = "`" + path + "`";
    auto session = test.GetClient().GetSession().GetValueSync().GetSession();
    const auto read = session.ExecuteQuery("SELECT COUNT(*) FROM " + table + " WHERE a IS NULL AND b BETWEEN 100 AND 110;",
                                 TTxControl::BeginTx(TTxSettings::SerializableRW()))
                          .GetValueSync();
    UNIT_ASSERT_C(read.IsSuccess(), path << ": " << read.GetIssues().ToString());
    CompareYson("[[0u]]", FormatResultSetYson(read.GetResultSet(0)), path);
    UNIT_ASSERT(read.GetTransaction());

    const TString other = intoRange ? "(NULL, 105, 1)" : "(0, 105, 1)";
    const auto concurrent = test.Run("UPSERT INTO " + table + " (a, b, v) VALUES " + other + ";");
    UNIT_ASSERT_C(concurrent.IsSuccess(), path << ": " << concurrent.GetIssues().ToString());

    const TString own = intoRange ? "(50, 50, 1)" : "(51, 51, 1)";
    const auto commit = session.ExecuteQuery("UPSERT INTO " + table + " (a, b, v) VALUES " + own + ";",
                                   TTxControl::Tx(*read.GetTransaction()).CommitTx())
                            .GetValueSync();
    if (intoRange) {
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::ABORTED, path << ": " << commit.GetIssues().ToString());
    } else {
        UNIT_ASSERT_C(commit.IsSuccess(), path << ": " << commit.GetIssues().ToString());
    }
}

}   // namespace

Y_UNIT_TEST_SUITE(KqpOlapNullablePkWrite) {
    // INSERT, UPSERT, REPLACE and BulkUpsert of rows with NULL key cells.
    Y_UNIT_TEST(WriteModes) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1, 4 });

        test.Write(twins, "INSERT INTO $T (a, b, v) VALUES (NULL, NULL, 1), (NULL, 1, 2), (1, NULL, 3), (1, 1, 4);");
        test.Expect(twins, AllKeyValue, "[[#;#;[1]];[#;[1];[2]];[[1];#;[3]];[[1];[1];[4]]]");

        // an existing key gets a new version, a new key gets a row
        test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, 1, 20), (2, NULL, 5);");
        test.Write(twins, "REPLACE INTO $T (a, b, v) VALUES (NULL, NULL, 10), (3, NULL, 6);");
        test.Expect(twins, AllKeyValue, "[[#;#;[10]];[#;[1];[20]];[[1];#;[3]];[[1];[1];[4]];[[2];#;[5]];[[3];#;[6]]]");

        // INSERT of an existing key with a NULL cell fails as a whole: the new key of the same statement is not written
        test.WriteFails(twins, "INSERT INTO $T (a, b, v) VALUES (7, 7, 7), (NULL, NULL, 100);");
        test.WriteFails(twins, "INSERT INTO $T (a, b, v) VALUES (8, 8, 8), (2, NULL, 100);");
        test.Expect(twins, "SELECT COUNT(*) FROM $T WHERE a IN (7, 8);", "[[0u]]");
        test.CheckSame(twins, AllKeyValue);

        // rows read from the table itself
        test.Write(twins, "UPSERT INTO $T (a, b, v) SELECT a, b + 100 AS b, v FROM $T WHERE a IS NULL AND b IS NOT NULL;");
        test.Write(twins, "INSERT INTO $T (a, b, v) SELECT a + 100 AS a, b, v FROM $T WHERE a IS NOT NULL AND b IS NULL;");
        test.CheckSame(twins, AllKeyValue);
        test.Expect(twins, "SELECT a, b, v FROM $T WHERE b = 101 OR a > 100 ORDER BY a, b;",
            "[[#;[101];[20]];[[101];#;[3]];[[102];#;[5]];[[103];#;[6]]]");

        BulkUpsert(test, twins, { { std::nullopt, 50, 500 }, { 50, std::nullopt, 501 }, { std::nullopt, std::nullopt, 502 }, { 60, 60, std::nullopt } });
        test.CheckSame(twins, AllKeyValue);
        test.Expect(twins, "SELECT a, b, v FROM $T WHERE b = 50 OR a = 50 OR a = 60 OR (a IS NULL AND b IS NULL) ORDER BY a, b;",
            "[[#;#;[502]];[#;[50];[500]];[[50];#;[501]];[[60];[60];#]]");

        // an Arrow batch with a validity bitmap in the key columns, as BulkUpsert sends it
        for (const TString& path : twins.Column) {
            const TVector<TTestHelper::TColumnSchema> schema = {
                TTestHelper::TColumnSchema().SetName("a").SetType(NScheme::NTypeIds::Int64),
                TTestHelper::TColumnSchema().SetName("b").SetType(NScheme::NTypeIds::Int64),
                TTestHelper::TColumnSchema().SetName("v").SetType(NScheme::NTypeIds::Int32),
            };
            TTestHelper::TColumnTable table;
            table.SetName(path).SetPrimaryKey({ "a", "b" }).SetSchema(schema);
            TTestHelper::TUpdatesBuilder updates(table.GetArrowSchema(schema));
            updates.AddRow().AddNull().Add<i64>(70).Add<i32>(700);
            updates.AddRow().Add<i64>(70).AddNull().Add<i32>(701);
            updates.AddRow().AddNull().AddNull().Add<i32>(702);
            test.GetHelper().BulkUpsert(table, updates);
        }
        {
            const auto result = test.Run(TTwinTables::For("UPSERT INTO $T (a, b, v) VALUES (NULL, 70, 700), (70, NULL, 701), (NULL, NULL, 702);", twins.Row));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        test.CheckSame(twins, AllKeyValue);
        test.Expect(twins, "SELECT v FROM $T WHERE b = 70 OR a = 70 OR (a IS NULL AND b IS NULL) ORDER BY a, b;", "[[[702]];[[700]];[[701]]]");

        CompactAndCheckMerged(test, twins);
        test.CheckSame(twins, AllKeyValue, "", "after compaction");
    }

    // BulkUpsert of CSV text, which the server parses itself: an empty field of a key column, or a field equal to the
    // null value the request declares, is a NULL key cell. `ydb import file csv` parses the file on the client and
    // sends typed values or Arrow batches, which WriteModes covers.
    Y_UNIT_TEST(BulkUpsertCsv) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1, 4 });
        auto client = test.GetKikimr().GetTableClient();
        const auto upsert = [&](const TTwins& tables, const TString& csv, const Ydb::Formats::CsvSettings& csvSettings) {
            NYdb::NTable::TBulkUpsertSettings settings;
            settings.FormatSettings(csvSettings.SerializeAsString());
            for (const TString& path : tables.All()) {
                const auto result = client.BulkUpsert(path, NYdb::NTable::EDataFormat::CSV, csv, {}, settings).ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), path << ": " << result.GetIssues().ToString());
            }
        };

        // the fields go in the order of the table columns: a, b, v
        upsert(twins, ",,1\n,1,2\n1,,3\n1,1,4\n", {});
        test.Expect(twins, AllKeyValue, "[[#;#;[1]];[#;[1];[2]];[[1];#;[3]];[[1];[1];[4]]]");

        // a file with a header, another delimiter and a word for NULL; the existing keys get new versions
        Ydb::Formats::CsvSettings marked;
        marked.set_header(true);
        marked.set_delimiter(";");
        marked.set_null_value("NULL");
        upsert(twins, "a;b;v\nNULL;NULL;10\nNULL;1;20\n2;NULL;5\n1;NULL;30\n", marked);
        test.Expect(twins, AllKeyValue, "[[#;#;[10]];[#;[1];[20]];[[1];#;[30]];[[1];[1];[4]];[[2];#;[5]]]");
        CompactAndCheckMerged(test, twins);
        test.Expect(twins, AllKeyValue, "[[#;#;[10]];[#;[1];[20]];[[1];#;[30]];[[1];[1];[4]];[[2];#;[5]]]");

        // a string key column: only a field without quotes can be NULL, an empty string in quotes is a value
        const TTwins strings = test.Create("csv_s", "k Utf8, id Uint64 NOT NULL, v Int32, PRIMARY KEY (k, id)", "id", { 1, 4 });
        const TString allStrings = "SELECT k, id, v FROM $T ORDER BY k, id;";
        Ydb::Formats::CsvSettings word;
        word.set_null_value("NULL");
        upsert(strings, "NULL,1,1\nx,2,2\nNULL,3,3\n", word);
        upsert(strings, ",4,4\n\"\",5,5\ny,6,6\n", {});
        const TString stringRows = R"([[#;1u;[1]];[#;3u;[3]];[#;4u;[4]];[[""];5u;[5]];[["x"];2u;[2]];[["y"];6u;[6]]])";
        test.Expect(strings, allStrings, stringRows);
        test.Compact(strings);
        test.Expect(strings, allStrings, stringRows);
    }

    // Rows of one batch with the same key are one row, and the last of them is the one that stays. NULL cells are a
    // part of the key like any value.
    Y_UNIT_TEST(SameKeyTwiceInOneBatch) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1, 4 });

        test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, 1, 1), (2, 2, 7), (NULL, NULL, 3), (NULL, 1, 2), (1, NULL, 5), "
                          "(NULL, NULL, 4), (2, 2, 8), (1, NULL, 6);");
        test.Expect(twins, AllKeyValue, "[[#;#;[4]];[#;[1];[2]];[[1];#;[6]];[[2];[2];[8]]]");

        BulkUpsert(test, twins, { { std::nullopt, 1, 11 }, { 2, 2, 17 }, { std::nullopt, std::nullopt, 13 }, { std::nullopt, 1, 12 },
                                    { 1, std::nullopt, 15 }, { std::nullopt, std::nullopt, 14 }, { 2, 2, 18 }, { 1, std::nullopt, 16 } });
        test.Expect(twins, AllKeyValue, "[[#;#;[14]];[#;[1];[12]];[[1];#;[16]];[[2];[2];[18]]]");

        CompactAndCheckMerged(test, twins);
        test.Expect(twins, AllKeyValue, "[[#;#;[14]];[#;[1];[12]];[[1];#;[16]];[[2];[2];[18]]]");
    }

    // UPSERT of a part of the columns: the shard has to find the stored row by a key with NULL cells and keep the
    // columns the statement does not set. REPLACE resets them.
    Y_UNIT_TEST(PartialUpsertKeepsOtherColumns) {
        TTwinTables test;
        const TTwins twins = test.Create("pq", "a Int64, b Int64, p Int32, q Int32, PRIMARY KEY (a, b)", "a", { 1, 4 });
        const TString all = "SELECT a, b, p, q FROM $T ORDER BY a, b;";

        test.Write(twins, "UPSERT INTO $T (a, b, p, q) VALUES (NULL, 1, 10, 20), (1, NULL, 11, 21), (1, 0, 12, 22);");
        // (NULL, 1) exists, (2, NULL) does not
        test.Write(twins, "UPSERT INTO $T (a, b, p) VALUES (NULL, 1, 100), (2, NULL, 200);");
        test.Expect(twins, all, "[[#;[1];[100];[20]];[[1];#;[11];[21]];[[1];[0];[12];[22]];[[2];#;[200];#]]");

        test.Write(twins, "UPSERT INTO $T (a, b, q) VALUES (1, NULL, 210), (NULL, NULL, 5);");
        test.Expect(twins, all, "[[#;#;#;[5]];[#;[1];[100];[20]];[[1];#;[11];[210]];[[1];[0];[12];[22]];[[2];#;[200];#]]");

        // the stored row is in a merged portion now
        test.Compact(twins);
        test.Write(twins, "UPSERT INTO $T (a, b, p) VALUES (NULL, NULL, 50), (1, NULL, 110);");
        test.Expect(twins, all, "[[#;#;[50];[5]];[#;[1];[100];[20]];[[1];#;[110];[210]];[[1];[0];[12];[22]];[[2];#;[200];#]]");

        test.Write(twins, "REPLACE INTO $T (a, b, p) VALUES (NULL, 1, 300), (1, NULL, 310);");
        test.Expect(twins, all, "[[#;#;[50];[5]];[#;[1];[300];#];[[1];#;[310];#];[[1];[0];[12];[22]];[[2];#;[200];#]]");

        // a key column the statement does not name is not NULL, it is missing
        test.WriteFails(twins, "UPSERT INTO $T (b, p) VALUES (1, 400);");
        test.WriteFails(twins, "INSERT INTO $T (a, p) VALUES (9, 400);");
        test.CheckSame(twins, all);
    }

    // The shard hash skips NULL cells, so (NULL, "x") and ("x", NULL) get the same hash, as do (NULL, "") and ("", NULL).
    // They are different keys all the same: each is a row of its own and a write to one leaves the other alone.
    Y_UNIT_TEST(KeysWithEqualHashStayDistinct) {
        TTwinTables test;
        const TTwins twins = test.Create("hc", "a Utf8, b Utf8, m Int32, PRIMARY KEY (a, b)", "a, b", { 1, 4 });
        const TString all = "SELECT a, b, m FROM $T ORDER BY a, b;";

        test.Write(twins, R"(UPSERT INTO $T (a, b, m) VALUES (NULL, NULL, 1), (NULL, "", 2), ("", NULL, 3), ("", "", 4), (NULL, "x", 5), ("x", NULL, 6);)");
        test.Expect(twins, all, R"([[#;#;[1]];[#;[""];[2]];[#;["x"];[5]];[[""];#;[3]];[[""];[""];[4]];[["x"];#;[6]]])");

        test.Write(twins, R"(UPSERT INTO $T (a, b, m) VALUES (NULL, "x", 50);)");
        test.Write(twins, R"(UPDATE $T SET m = 60 WHERE a = "x" AND b IS NULL;)");
        test.Write(twins, R"(UPDATE $T SET m = 20 WHERE a IS NULL AND b = "";)");
        test.Expect(twins, all, R"([[#;#;[1]];[#;[""];[20]];[#;["x"];[50]];[[""];#;[3]];[[""];[""];[4]];[["x"];#;[60]]])");

        CompactAndCheckMerged(test, twins);
        test.Expect(twins, all, R"([[#;#;[1]];[#;[""];[20]];[#;["x"];[50]];[[""];#;[3]];[[""];[""];[4]];[["x"];#;[60]]])");

        test.Write(twins, R"(DELETE FROM $T WHERE a IS NULL AND b = "x";)");
        test.Write(twins, R"(DELETE FROM $T WHERE a = "" AND b IS NULL;)");
        test.Expect(twins, all, R"([[#;#;[1]];[#;[""];[20]];[[""];[""];[4]];[["x"];#;[60]]])");
        test.Compact(twins);
        test.Expect(twins, all, R"([[#;#;[1]];[#;[""];[20]];[[""];[""];[4]];[["x"];#;[60]]])");

        // the same with numbers: NULL is not 0
        const TTwins numbers = test.Create("hci", "a Int64, b Int64, m Int32, PRIMARY KEY (a, b)", "a, b", { 1, 4 });
        test.Write(numbers, "UPSERT INTO $T (a, b, m) VALUES (NULL, NULL, 1), (NULL, 0, 2), (0, NULL, 3), (0, 0, 4);");
        test.Write(numbers, "UPSERT INTO $T (a, b, m) VALUES (0, NULL, 30);");
        test.Write(numbers, "DELETE FROM $T WHERE a IS NULL AND b = 0;");
        test.Expect(numbers, all, "[[#;#;[1]];[[0];#;[30]];[[0];[0];[4]]]");
        test.Compact(numbers);
        test.Expect(numbers, all, "[[#;#;[1]];[[0];#;[30]];[[0];[0];[4]]]");
    }

    // UPDATE and DELETE that find rows by NULL key cells, one statement at a time.
    Y_UNIT_TEST(UpdateAndDelete) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1, 4 });
        FillKeyValue(test, twins);

        const auto apply = [&](const TString& statement) {
            test.Write(twins, statement);
            test.CheckSame(twins, AllKeyValue, "", statement);
        };
        apply("UPDATE $T SET v = v + 100 WHERE a IS NULL;");
        test.Expect(twins, "SELECT v FROM $T WHERE v > 100 ORDER BY v;", "[[[101]];[[102]];[[103]];[[104]]]");
        apply("UPDATE $T SET v = v + 1000 WHERE a = 1 AND b IS NULL;");
        test.Expect(twins, "SELECT a, b FROM $T WHERE v > 1000;", "[[[1];#]]");
        apply("UPDATE $T SET v = -v WHERE b IS NULL;");
        apply("UPDATE $T SET v = 0 WHERE a IS NULL AND b > 0;");
        // the row (NULL, 99) does not exist: UPDATE ON does not create it
        apply("UPDATE $T ON SELECT * FROM AS_TABLE([<|a: Nothing(Int64?), b: Just(1l), v: Just(777)|>, "
              "<|a: Nothing(Int64?), b: Just(99l), v: Just(778)|>, <|a: Just(2l), b: Nothing(Int64?), v: Just(779)|>]);");
        test.Expect(twins, "SELECT a, b, v FROM $T WHERE v > 770 ORDER BY a, b;", "[[#;[1];[777]];[[2];#;[779]]]");

        // a key column cannot be updated, to NULL or to anything else
        test.WriteFails(twins, "UPDATE $T SET a = NULL WHERE a = 5;");
        test.WriteFails(twins, "UPDATE $T SET b = NULL WHERE a = 5;");
        test.CheckSame(twins, AllKeyValue);

        CompactAndCheckMerged(test, twins);
        test.CheckSame(twins, AllKeyValue, "", "after compaction");

        apply("DELETE FROM $T WHERE a IS NULL AND b = 1;");
        // (42, NULL) does not exist
        apply("DELETE FROM $T ON SELECT * FROM AS_TABLE([<|a: Just(1l), b: Nothing(Int64?)|>, <|a: Nothing(Int64?), b: Nothing(Int64?)|>, "
              "<|a: Just(42l), b: Nothing(Int64?)|>]);");
        test.Expect(twins, "SELECT a, b FROM $T WHERE a IS NULL OR a = 1 ORDER BY a, b;", "[[#;[0]];[#;[5]];[[1];[1]];[[1];[5]]]");
        apply("DELETE FROM $T WHERE (a, b) IN ((0, 0), (2, 0));");
        apply("DELETE FROM $T WHERE b IS NULL;");
        test.Expect(twins, "SELECT COUNT(*) FROM $T WHERE b IS NULL;", "[[0u]]");
        apply("DELETE FROM $T WHERE a IS NULL;");
        test.Expect(twins, "SELECT a, b FROM $T ORDER BY a, b;", "[[[-1];[1]];[[0];[5]];[[1];[1]];[[1];[5]];[[5];[5]]]");
        test.Compact(twins);
        test.CheckSame(twins, AllKeyValue, "", "after the second compaction");

        apply("DELETE FROM $T;");
        test.Expect(twins, "SELECT COUNT(*) FROM $T;", "[[0u]]");
        // deleted keys with NULL cells can be written again
        apply("UPSERT INTO $T (a, b, v) VALUES (NULL, NULL, 1), (NULL, 1, 2), (1, NULL, 3);");
        test.Compact(twins);
        test.Expect(twins, AllKeyValue, "[[#;#;[1]];[#;[1];[2]];[[1];#;[3]]]");
    }

    Y_UNIT_TEST(Transactions) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1, 4 });
        test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, 1, 1), (1, NULL, 1);");
        for (const TString& path : twins.All()) {
            CheckWriteConflict(test, path);
            CheckUncommittedRow(test, path);
        }
        test.CheckSame(twins, AllKeyValue);
    }

    Y_UNIT_TEST_TWIN(PhantomInEmptyNullRange, IntoRange) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1, 4 });
        test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, 1, 1), (NULL, 200, 1), (0, 100, 1), (1, NULL, 1);");
        for (const TString& path : twins.All()) {
            CheckPhantom(test, path, IntoRange);
        }
        test.CheckSame(twins, AllKeyValue);
    }

    // The other columns of a table change while portions written before the change still hold the NULL keys.
    Y_UNIT_TEST(SchemaChangeOverOldPortions) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1, 4 });
        FillKeyValue(test, twins);
        for (const TString& path : twins.All()) {
            test.Ddl("ALTER TABLE `" + path + "` ADD COLUMN extra Utf8;");
        }
        const TString all = "SELECT a, b, v, extra FROM $T ORDER BY a, b;";
        test.CheckSame(twins, all, "", "column added");
        test.Write(twins, R"(UPSERT INTO $T (a, b, extra) VALUES (NULL, 1, "new"), (1, NULL, "new"), (NULL, 9, "new");)");
        test.Write(twins, R"(UPDATE $T SET extra = "null key" WHERE a IS NULL AND extra IS NULL;)");
        test.CheckSame(twins, all, "", "rows written with the new column");
        test.Expect(twins, "SELECT b, v, extra FROM $T WHERE a IS NULL ORDER BY b;",
            R"([[#;[1];["null key"]];[[0];[2];["null key"]];[[1];[3];["new"]];[[5];[4];["null key"]];[[9];#;["new"]]])");

        CompactAndCheckMerged(test, twins);
        test.CheckSame(twins, all, "", "after compaction");

        for (const TString& path : twins.All()) {
            test.Ddl("ALTER TABLE `" + path + "` DROP COLUMN v;");
        }
        test.CheckSame(twins, "SELECT a, b, extra FROM $T ORDER BY a, b;", "", "column dropped");
        test.Write(twins, R"(UPSERT INTO $T (a, b, extra) VALUES (NULL, NULL, "last");)");
        test.Reboot(twins);
        test.CheckSame(twins, "SELECT a, b, extra FROM $T ORDER BY a, b;", "", "after restart");
    }
}

}   // namespace NKikimr::NKqp::NNullablePk
