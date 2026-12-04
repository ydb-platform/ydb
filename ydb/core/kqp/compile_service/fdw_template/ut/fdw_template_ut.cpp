#include <ydb/core/kqp/compile_service/fdw_template/fdw_template.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr::NKqp;

Y_UNIT_TEST_SUITE(FdwQueryTemplate) {
    Y_UNIT_TEST(RenamesPoolTablesConsistently) {
        constexpr const char* shared = "_pool_7631c1c1-10fc-49f6-8842-5c0d26c37323";
        const TString text = TStringBuilder()
            << "PRAGMA TablePathPrefix = \"//Root/\";\n"
            // The same table in two roles and an absolute path for another one.
            << "SELECT t1.v, `_temp/_pool_7`.v AS x FROM `_temp/_pool_7` AS t1\n"
            << "JOIN `/Root/_temp/" << shared << "` AS `t2` ON t1.id = t2.id\n"
            << "JOIN `_temp/_pool_7` AS t3 ON t1.id = t3.id\n"
            // Regular tables, literals and comments keep their pool-like text.
            << "JOIN `_temp/regular` AS r ON r.id = t1.id\n"
            << "WHERE t1.s = '_temp/_pool_7' /* _temp/_pool_9 */ -- `_temp/_pool_8`\n";
        const auto result = MakeFdwQueryTemplate(text);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Text,
            "PRAGMA TablePathPrefix = \"//Root/\";\n"
            "SELECT t1.v, `_temp/__fdw_slot_0`.v AS x FROM `_temp/__fdw_slot_0` AS t1\n"
            "JOIN `/Root/_temp/__fdw_slot_1` AS `t2` ON t1.id = t2.id\n"
            "JOIN `_temp/__fdw_slot_0` AS t3 ON t1.id = t3.id\n"
            "JOIN `_temp/regular` AS r ON r.id = t1.id\n"
            "WHERE t1.s = '_temp/_pool_7' /* _temp/_pool_9 */ -- `_temp/_pool_8`\n");
        UNIT_ASSERT_VALUES_EQUAL(result->PoolNames.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(result->PoolNames[0], "_pool_7");
        UNIT_ASSERT_VALUES_EQUAL(result->PoolNames[1], shared);
    }

    Y_UNIT_TEST(LeavesUnsafeTextsAlone) {
        // No pool table: a regular table in _temp, a name that is not a pool id, a literal only.
        UNIT_ASSERT(!MakeFdwQueryTemplate("SELECT 1 FROM `_temp/regular`"));
        UNIT_ASSERT(!MakeFdwQueryTemplate("SELECT 1 FROM `_temp/_pool_invalid`"));
        UNIT_ASSERT(!MakeFdwQueryTemplate("SELECT '_temp/_pool_1'"));
        // An escaped name resolves in the translator, not in the text.
        UNIT_ASSERT(!MakeFdwQueryTemplate("SELECT * FROM `_temp/_\\x70ool_1`"));
        // A slot name already in the text could collide with the renamed tables.
        UNIT_ASSERT(!MakeFdwQueryTemplate("SELECT * FROM `_temp/_pool_1` AS `__fdw_slot_0`"));
        // The lexer rejects an unterminated identifier.
        UNIT_ASSERT(!MakeFdwQueryTemplate("SELECT * FROM `_temp/_pool_1"));
    }
}
