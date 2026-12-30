#include "dataset.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

namespace NKikimr::NKqp::NNullablePk {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

void DdlFails(TTwinTables& test, const TString& sql, const TString& messagePart) {
    const auto result = test.GetClient().ExecuteQuery(sql, TTxControl::NoTx()).GetValueSync();
    UNIT_ASSERT_C(!result.IsSuccess(), "accepted: " << sql);
    UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), messagePart, sql);
}

// A table with the single key column `k` of the given type, nullable, and three rows: v is 0 for the NULL key,
// 1 for the low value and 2 for the high one, so the expected answers do not depend on the type.
// With valuesOrdered = false nothing is expected of the order of the two values, only of the place of NULL.
void CheckKeyType(const TString& name, const TString& type, const TString& low, const TString& high, const bool valuesOrdered = true) {
    TTwinTables test;
    const TTwins twins = test.Create("t_" + name, "k " + type + ", v Int32, PRIMARY KEY (k)", "k", { 1, 4 });

    auto session = test.GetKikimr().GetTableClient().CreateSession().GetValueSync().GetSession();
    for (const TString& path : twins.All()) {
        const auto described = session.DescribeTable(path).GetValueSync();
        UNIT_ASSERT_C(described.IsSuccess(), path << ": " << described.GetIssues().ToString());
        bool found = false;
        for (const auto& column : described.GetTableDescription().GetTableColumns()) {
            if (column.Name == "k") {
                found = true;
                UNIT_ASSERT_C(TTypeParser(column.Type).GetKind() == TTypeParser::ETypeKind::Optional, path << ": the key column is not optional");
                UNIT_ASSERT_C(!column.NotNull.value_or(false), path << ": the key column is NOT NULL");
            }
        }
        UNIT_ASSERT_C(found, path);
    }

    // three portions, the NULL key between the two values
    test.Write(twins, "INSERT INTO $T (k, v) VALUES (" + high + ", 2);");
    test.Write(twins, "INSERT INTO $T (k, v) VALUES (NULL, 0);");
    test.Write(twins, "INSERT INTO $T (k, v) VALUES (" + low + ", 1);");

    const auto check = [&](const TString& nullValue) {
        const TString null = "[[" + nullValue + "]]";
        // NULL is the first key in ascending order and the last one in descending order
        test.Expect(twins, "SELECT v FROM $T ORDER BY k LIMIT 1;", "[" + null + "]");
        test.Expect(twins, "SELECT v FROM $T ORDER BY k DESC LIMIT 1 OFFSET 2;", "[" + null + "]");
        test.Expect(twins, "SELECT v FROM $T WHERE k IS NULL;", "[" + null + "]");
        test.Expect(twins, "SELECT v FROM $T WHERE k IS NOT NULL ORDER BY v;", "[[[1]];[[2]]]");
        test.Expect(twins, "SELECT v FROM $T WHERE k = " + low + ";", "[[[1]]]");
        test.Expect(twins, "SELECT v FROM $T WHERE k != " + low + ";", "[[[2]]]");
        test.Expect(twins, "SELECT v FROM $T WHERE k IN (" + low + ", " + high + ") ORDER BY v;", "[[[1]];[[2]]]");
        test.Expect(twins, "SELECT COUNT(*), COUNT(k), COUNT(DISTINCT k) FROM $T;", "[[3u;2u;2u]]");
        test.Expect(twins, "SELECT k IS NULL AS n, COUNT(*) AS c FROM $T GROUP BY k ORDER BY n DESC;", "[[%true;1u];[%false;1u];[%false;1u]]");
        if (valuesOrdered) {
            test.Expect(twins, "SELECT v FROM $T ORDER BY k;", "[" + null + ";[[1]];[[2]]]");
            test.Expect(twins, "SELECT v FROM $T ORDER BY k DESC;", "[[[2]];[[1]];" + null + "]");
            test.Expect(twins, "SELECT v FROM $T ORDER BY k DESC LIMIT 1;", "[[[2]]]");
            test.Expect(twins, "SELECT v FROM $T WHERE k > " + low + ";", "[[[2]]]");
            test.Expect(twins, "SELECT v FROM $T WHERE k < " + high + ";", "[[[1]]]");
            test.Expect(twins, "SELECT v FROM $T WHERE k >= " + low + " ORDER BY k;", "[[[1]];[[2]]]");
            test.Expect(twins, "SELECT MIN(k) = " + low + ", MAX(k) = " + high + " FROM $T;", "[[[%true];[%true]]]");
            // the values themselves, as each kind of table returns them
            test.CheckSame(twins, std::vector<TString>{
                                      "SELECT k, v FROM $T ORDER BY k;",
                                      "SELECT k, COUNT(*) AS c FROM $T GROUP BY k ORDER BY k;",
                                      "SELECT DISTINCT k FROM $T ORDER BY k DESC;",
                                  });
        } else {
            test.CheckSame(twins, "SELECT k, v FROM $T ORDER BY v;");
        }
    };
    check("0");

    // a new version of the NULL key, merged with the old one, then no NULL key at all
    test.Write(twins, "UPSERT INTO $T (k, v) VALUES (NULL, 10);");
    check("10");
    test.Compact(twins);
    check("10");
    test.Reboot(twins);
    check("10");
    test.Write(twins, "DELETE FROM $T WHERE k IS NULL;");
    test.Expect(twins, "SELECT v FROM $T ORDER BY v;", "[[[1]];[[2]]]");
    test.Expect(twins, "SELECT COUNT(*) FROM $T WHERE k IS NULL;", "[[0u]]");
}

#define Y_UNIT_TEST_KEY_TYPE(Name, type, low, high) \
    Y_UNIT_TEST(KeyType##Name) {                    \
        CheckKeyType(#Name, type, low, high);       \
    }

}   // namespace

Y_UNIT_TEST_SUITE(KqpOlapNullablePkSchema) {
    // every type a column table accepts in a primary key (TOlapColumnBase::IsAllowedPkType)
    Y_UNIT_TEST_KEY_TYPE(Bool, "Bool", "false", "true")
    Y_UNIT_TEST_KEY_TYPE(Int8, "Int8", "-1t", "1t")
    Y_UNIT_TEST_KEY_TYPE(Uint8, "Uint8", "1ut", "2ut")
    Y_UNIT_TEST_KEY_TYPE(Int16, "Int16", "-1s", "1s")
    Y_UNIT_TEST_KEY_TYPE(Uint16, "Uint16", "1us", "2us")
    Y_UNIT_TEST_KEY_TYPE(Int32, "Int32", "-1", "1")
    Y_UNIT_TEST_KEY_TYPE(Uint32, "Uint32", "1u", "2u")
    Y_UNIT_TEST_KEY_TYPE(Int64, "Int64", "-1l", "1l")
    Y_UNIT_TEST_KEY_TYPE(Uint64, "Uint64", "1ul", "2ul")
    Y_UNIT_TEST_KEY_TYPE(String, "String", "\"\"", "\"b\"")
    Y_UNIT_TEST_KEY_TYPE(Utf8, "Utf8", "\"\"u", "\"b\"u")
    Y_UNIT_TEST_KEY_TYPE(Date, "Date", "Date(\"2020-01-01\")", "Date(\"2021-01-01\")")
    Y_UNIT_TEST_KEY_TYPE(Datetime, "Datetime", "Datetime(\"2020-01-01T00:00:00Z\")", "Datetime(\"2021-01-01T00:00:00Z\")")
    Y_UNIT_TEST_KEY_TYPE(Timestamp, "Timestamp", "Timestamp(\"2020-01-01T00:00:00Z\")", "Timestamp(\"2021-01-01T00:00:00Z\")")
    Y_UNIT_TEST_KEY_TYPE(Interval, "Interval", "Interval(\"-PT1S\")", "Interval(\"PT1S\")")
    Y_UNIT_TEST_KEY_TYPE(Date32, "Date32", "Date32(\"1960-01-01\")", "Date32(\"2020-01-01\")")
    Y_UNIT_TEST_KEY_TYPE(Datetime64, "Datetime64", "Datetime64(\"1960-01-01T00:00:00Z\")", "Datetime64(\"2020-01-01T00:00:00Z\")")
    Y_UNIT_TEST_KEY_TYPE(Timestamp64, "Timestamp64", "Timestamp64(\"1960-01-01T00:00:00Z\")", "Timestamp64(\"2020-01-01T00:00:00Z\")")
    Y_UNIT_TEST_KEY_TYPE(Interval64, "Interval64", "Interval64(\"-PT1S\")", "Interval64(\"PT1S\")")
    // The values of a Decimal key are still ordered by their bytes in a column table (test_primary_key_ordering.py
    // expects its test_decimal to fail), so only the place of NULL is checked.
    Y_UNIT_TEST(KeyTypeDecimal) {
        CheckKeyType("Decimal", "Decimal(22, 9)", "Decimal(\"-1.5\", 22, 9)", "Decimal(\"2.5\", 22, 9)", /*valuesOrdered=*/false);
    }
    Y_UNIT_TEST_KEY_TYPE(DyNumber, "DyNumber", "DyNumber(\"-1.5\")", "DyNumber(\"2.5\")")
    Y_UNIT_TEST_KEY_TYPE(Uuid, "Uuid", "Uuid(\"00000000-0000-0000-0000-000000000001\")", "Uuid(\"00000000-0000-0000-0000-000000000002\")")

    // Without the flag a nullable key column is refused wherever a column table schema is created.
    Y_UNIT_TEST(FlagOffRejectsNullableKeys) {
        TTwinTables test(TOptions{ .AllowNullableKeys = false });
        const TString refused = "Nullable key column 'k'";
        DdlFails(test, "CREATE TABLE `/Root/plain` (k Int64, v Int32, PRIMARY KEY (k)) PARTITION BY HASH(k) WITH (STORE = COLUMN);", refused);
        DdlFails(test, "CREATE TABLE `/Root/second` (id Int64 NOT NULL, k Utf8, v Int32, PRIMARY KEY (id, k)) PARTITION BY HASH(id) WITH (STORE = COLUMN);", refused);
        DdlFails(test, "CREATE TABLE `/Root/indexed` (k Int64, v Int32, PRIMARY KEY (k), INDEX idx_v LOCAL USING min_max ON (v)) "
                       "PARTITION BY HASH(k) WITH (STORE = COLUMN);", refused);
        DdlFails(test, "CREATE TABLESTORE `/Root/store` (k Int64, v Int32, PRIMARY KEY (k)) "
                       "WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4);", refused);

        // a row table may have it, and a column table cannot be created from its rows
        test.Ddl("CREATE TABLE `/Root/source` (k Int64, v Int32, PRIMARY KEY (k));");
        DdlFails(test, "CREATE TABLE `/Root/copy` (PRIMARY KEY (k)) PARTITION BY HASH(k) WITH (STORE = COLUMN) AS SELECT k, v FROM `/Root/source`;", refused);

        // NOT NULL key columns are not affected
        test.Ddl("CREATE TABLE `/Root/strict` (k Int64 NOT NULL, v Int32, PRIMARY KEY (k)) PARTITION BY HASH(k) WITH (STORE = COLUMN);");
        const auto written = test.Run("UPSERT INTO `/Root/strict` (k, v) VALUES (1, 1);");
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        const auto nullKey = test.Run("UPSERT INTO `/Root/strict` (k, v) VALUES (NULL, 1);");
        UNIT_ASSERT_C(!nullKey.IsSuccess(), "NULL is accepted in a NOT NULL key column");
    }

    // The flag is asked when a table is created. A table that has nullable key columns stays fully usable after the
    // flag is turned off: it can be written, read and altered.
    Y_UNIT_TEST(TableOutlivesTheFlag) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1, 4 });
        FillKeyValue(test, twins);
        test.GetKikimr().GetTestServer().GetRuntime()->GetAppData().ColumnShardConfig.SetAllowNullableColumnsInPK(false);
        DdlFails(test, "CREATE TABLE `/Root/late` (k Int64, v Int32, PRIMARY KEY (k)) PARTITION BY HASH(k) WITH (STORE = COLUMN);", "Nullable key column 'k'");

        test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, 40, 40), (40, NULL, 41);");
        for (const TString& path : twins.All()) {
            test.Ddl("ALTER TABLE `" + path + "` ADD COLUMN extra Utf8;");
        }
        for (const TString& path : twins.Column) {
            // on a key column: every portion has it (an index on a column that some portions lack is another matter)
            test.Ddl("ALTER TABLE `" + path + "` ADD INDEX idx_b LOCAL USING bloom_filter ON (b);");
        }
        test.Write(twins, R"(UPSERT INTO $T (a, b, extra) VALUES (NULL, 41, "x"), (NULL, NULL, "y");)");
        test.Reboot(twins);
        test.CheckSame(twins, "SELECT a, b, v, extra FROM $T ORDER BY a, b;");
        test.Compact(twins);
        test.CheckSame(twins, "SELECT a, b, v, extra FROM $T ORDER BY a, b;");
        test.Expect(twins, "SELECT a, b, v, extra FROM $T WHERE b >= 40 OR a = 40 OR extra IS NOT NULL ORDER BY a, b;",
            R"([[#;#;[1];["y"]];[#;[40];[40];#];[#;[41];#;["x"]];[[40];#;[41];#]])");
    }

    // Tables of a table store take the key from the store's schema preset.
    Y_UNIT_TEST(TableStore) {
        TTwinTables test;
        const TString columns = "a Int64, b Int64, v Int32, PRIMARY KEY (a, b)";
        test.Ddl("CREATE TABLESTORE `/Root/store` (" + columns + ") WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4);");
        TTwins twins;
        twins.Row = "/Root/kv_ds";
        test.Ddl("CREATE TABLE `" + twins.Row + "` (" + columns + ");");
        for (const ui32 shards : { 1, 4 }) {
            const TString path = TStringBuilder() << "/Root/store/kv" << shards;
            test.Ddl(TStringBuilder() << "CREATE TABLE `" << path << "` (" << columns << ") PARTITION BY HASH(a) "
                                      << "WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = " << shards << ");");
            twins.Column.push_back(path);
        }
        FillKeyValue(test, twins);
        test.CheckSame(twins, KeyValueFilterQueries(), "", "table store");
        test.Reboot(twins);
        test.CheckSame(twins, KeyValueFilterQueries(), "", "table store after restart");
    }

    // CREATE TABLE AS SELECT copies NULL keys into a column table created by the same statement.
    Y_UNIT_TEST(CreateTableAsSelect) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1, 4 });
        FillKeyValue(test, twins);

        TTwins copies;
        copies.Row = twins.Row;
        ui32 index = 0;
        for (const TString& source : twins.All()) {
            const TString path = TStringBuilder() << "/Root/copy" << index++;
            test.Ddl(TStringBuilder() << "CREATE TABLE `" << path << "` (PRIMARY KEY (a, b)) PARTITION BY HASH(a, b) "
                                      << "WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4) AS SELECT a, b, v FROM `" << source << "`;");
            copies.Column.push_back(path);
        }
        test.Expect(copies, "SELECT a, b, v FROM $T ORDER BY a, b;", KeyValueRows());
        test.CheckSame(copies, KeyValueFilterQueries(), "", "copies");
        // the copies are ordinary tables
        test.Write(copies, "UPSERT INTO $T (a, b, v) VALUES (NULL, NULL, 100), (NULL, 8, 101);");
        test.Write(copies, "DELETE FROM $T WHERE a IS NULL AND b = 0;");
        test.Compact(copies);
        test.CheckSame(copies, KeyValueFilterQueries(), "", "copies after writes and compaction");
    }

    // Local indexes over nullable key columns: the answers stay the same and the indexes are consulted.
    Y_UNIT_TEST(LocalIndexes) {
        TTwinTables test;
        const TString columns = "a Int64, b Int64, v Int32, PRIMARY KEY (a, b)";
        TTwins twins;
        twins.Row = "/Root/kv_ds";
        test.Ddl("CREATE TABLE `" + twins.Row + "` (" + columns + ");");
        // indexes declared with the table
        test.Ddl("CREATE TABLE `/Root/kv_inline` (" + columns + ", INDEX idx_a_mm LOCAL USING min_max ON (a), "
                 "INDEX idx_b_mm LOCAL USING min_max ON (b), INDEX idx_b_bloom LOCAL USING bloom_filter ON (b)) "
                 "PARTITION BY HASH(a) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);");
        // and added to a table that has data
        test.Ddl("CREATE TABLE `/Root/kv_added` (" + columns + ") PARTITION BY HASH(a) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4);");
        twins.Column = { "/Root/kv_inline", "/Root/kv_added" };
        FillKeyValue(test, twins);
        test.Ddl("ALTER TABLE `/Root/kv_added` ADD INDEX idx_a_mm LOCAL USING min_max ON (a);");
        test.Ddl("ALTER TABLE `/Root/kv_added` ADD INDEX idx_b_mm LOCAL USING min_max ON (b);");
        test.Ddl("ALTER TABLE `/Root/kv_added` ADD INDEX idx_b_bloom LOCAL USING bloom_filter ON (b);");
        test.CheckSame(twins, KeyValueFilterQueries(), "", "indexes declared");

        // compaction writes portions that have the index data
        test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, 3, 30), (3, NULL, 31);");
        test.Compact(twins);
        test.CheckSame(twins, KeyValueFilterQueries(), "", "indexes built");

        auto& controller = test.GetController();
        const auto consulted = [&]() {
            return controller.GetIndexesSkippingOnSelect().Val() + controller.GetIndexesApprovedOnSelect().Val();
        };
        const i64 before = consulted();
        // no row has this value of b: the index of every portion is asked
        test.Expect(twins, "SELECT COUNT(*) FROM $T WHERE b = 123456;", "[[0u]]");
        UNIT_ASSERT_GT_C(consulted(), before, "no index was consulted for an equality on an indexed nullable key column");
        // an index must not hide the rows with NULL in its column
        test.Expect(twins, "SELECT COUNT(*) FROM $T WHERE b IS NULL;", "[[6u]]");
        test.Expect(twins, "SELECT COUNT(*) FROM $T WHERE a IS NULL;", "[[5u]]");
        test.Expect(twins, "SELECT v FROM $T WHERE a IS NULL AND b = 3;", "[[[30]]]");
        test.Reboot(twins);
        test.CheckSame(twins, KeyValueFilterQueries(), "", "after restart");
    }

    // A nullable key column stored with dictionary encoding: set at creation, switched on later and switched off.
    Y_UNIT_TEST(DictionaryEncodedKey) {
        TTwinTables test;
        TTwins twins;
        twins.Row = "/Root/dict_ds";
        test.Ddl("CREATE TABLE `/Root/dict_ds` (k Utf8, id Uint64 NOT NULL, v Int32, PRIMARY KEY (k, id));");
        test.Ddl("CREATE TABLE `/Root/dict_created` (k Utf8 ENCODING(DICT), id Uint64 NOT NULL, v Int32, PRIMARY KEY (k, id)) "
                 "PARTITION BY HASH(id) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);");
        test.Ddl("CREATE TABLE `/Root/dict_altered` (k Utf8, id Uint64 NOT NULL, v Int32, PRIMARY KEY (k, id)) "
                 "PARTITION BY HASH(id) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4);");
        twins.Column = { "/Root/dict_created", "/Root/dict_altered" };

        const std::vector<TString> queries = {
            "SELECT k, id, v FROM $T ORDER BY k, id;",
            "SELECT k, id, v FROM $T ORDER BY k DESC, id DESC;",
            "SELECT k, id, v FROM $T ORDER BY k, id LIMIT 3;",
            "SELECT k, id, v FROM $T ORDER BY k DESC, id DESC LIMIT 3;",
            "SELECT id, v FROM $T WHERE k IS NULL ORDER BY id;",
            "SELECT k, id FROM $T WHERE k IS NOT NULL ORDER BY k, id;",
            "SELECT k, id FROM $T WHERE k = \"\" ORDER BY id;",
            "SELECT k, id FROM $T WHERE k = \"a\" ORDER BY id;",
            "SELECT k, id FROM $T WHERE k > \"\" ORDER BY k, id;",
            "SELECT k, id FROM $T WHERE k IN (\"a\", \"\") ORDER BY k, id;",
            "SELECT k, id FROM $T WHERE k IS NULL AND id > 2 ORDER BY id;",
            "SELECT k, COUNT(*) AS c, SUM(v) AS s FROM $T GROUP BY k ORDER BY k;",
            "SELECT DISTINCT k FROM $T ORDER BY k;",
            "SELECT COUNT(*), COUNT(k), COUNT(DISTINCT k), MIN(k), MAX(k) FROM $T;",
        };

        // the first portion has nothing but NULL in the key column
        test.Write(twins, "UPSERT INTO $T (k, id, v) VALUES (NULL, 1, 1), (NULL, 2, 2), (NULL, 3, 3);");
        test.CheckSame(twins, queries, "", "only NULL keys");
        test.Write(twins, R"(UPSERT INTO $T (k, id, v) VALUES ("", 1, 4), ("a", 1, 5), ("b", 1, 6), (NULL, 4, 7);)");
        test.Write(twins, R"(UPSERT INTO $T (k, id, v) VALUES (NULL, 2, 20), ("a", 1, 50), ("", 2, 8);)");
        test.Write(twins, R"(UPSERT INTO $T (k, id, v) VALUES ("a", 2, 9), ("b", 2, 10), (NULL, 5, 11);)");
        test.Write(twins, "DELETE FROM $T WHERE k IS NULL AND id = 3;");
        test.CheckSame(twins, queries, "", "separate portions");
        test.Expect(twins, "SELECT id, v FROM $T WHERE k IS NULL ORDER BY id;", "[[1u;[1]];[2u;[20]];[4u;[7]];[5u;[11]]]");

        test.Ddl("ALTER TABLE `/Root/dict_altered` ALTER COLUMN k SET ENCODING(DICT);");
        test.Write(twins, R"(UPSERT INTO $T (k, id, v) VALUES (NULL, 6, 12), ("c", 1, 13), (NULL, 1, 100);)");
        test.CheckSame(twins, queries, "", "encoding switched on");
        test.Compact(twins);
        test.CheckSame(twins, queries, "", "after compaction");

        test.Ddl("ALTER TABLE `/Root/dict_created` ALTER COLUMN k SET ENCODING(OFF);");
        test.Write(twins, R"(UPSERT INTO $T (k, id, v) VALUES (NULL, 7, 14), ("", 3, 15);)");
        test.Write(twins, "DELETE FROM $T WHERE k = \"b\";");
        test.CheckSame(twins, queries, "", "encoding switched off");
        test.Compact(twins);
        test.Reboot(twins);
        test.CheckSame(twins, queries, "", "after compaction and restart");
        test.Expect(twins, "SELECT k, COUNT(*) AS c FROM $T GROUP BY k ORDER BY k;", R"([[#;6u];[[""];3u];[["a"];2u];[["c"];1u]])");
    }
}

}   // namespace NKikimr::NKqp::NNullablePk
