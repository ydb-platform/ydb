#include <ydb/core/kqp/common/simple/table_bindings.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(TableBindings) {
    Y_UNIT_TEST(ParsesAndResolves) {
        TString error;
        const auto bindings = TTableBindings::Parse(R"({"__ydb_bind/1":"/Root/other/t","__ydb_bind/0":"/Root/fdw/_temp/_pool_17"})", error);
        UNIT_ASSERT_C(bindings, error);
        UNIT_ASSERT_VALUES_EQUAL(bindings->Size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(*bindings->FindPhysical("__ydb_bind/0"), "/Root/fdw/_temp/_pool_17");
        UNIT_ASSERT_VALUES_EQUAL(*bindings->FindLogical("/Root/other/t"), "__ydb_bind/1");
        // The binding replaces the prefix the translator added; anything under the table follows.
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/__ydb_bind/0"), "/Root/fdw/_temp/_pool_17");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/__ydb_bind/1"), "/Root/other/t");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/__ydb_bind/0/by_v/indexImplTable"), "/Root/fdw/_temp/_pool_17/by_v/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("__ydb_bind/1/by_v/indexImplTable"), "/Root/other/t/by_v/indexImplTable");
        // Unknown names, longer names and names glued to another component stay as they are.
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/__ydb_bind/2"), "/Root/fdw/__ydb_bind/2");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/__ydb_bind/01"), "/Root/fdw/__ydb_bind/01");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/x__ydb_bind/0"), "/Root/fdw/x__ydb_bind/0");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/_temp/_pool_17"), "/Root/fdw/_temp/_pool_17");
        UNIT_ASSERT(bindings->IsBound("__ydb_bind/0"));
        UNIT_ASSERT(bindings->IsBound("/Root/__ydb_bind/0/by_v/indexImplTable"));
        UNIT_ASSERT(!bindings->IsBound("__ydb_bind/5"));
        UNIT_ASSERT_VALUES_EQUAL(bindings->ToJson(), R"({"__ydb_bind/0":"/Root/fdw/_temp/_pool_17","__ydb_bind/1":"/Root/other/t"})");
    }

    Y_UNIT_TEST(RendersText) {
        TString error;
        const auto bindings = TTableBindings::Parse(R"({"__ydb_bind/0":"/Root/_temp/_pool_17","__ydb_bind/1":"/Root/other/t"})", error);
        UNIT_ASSERT_C(bindings, error);
        // The directory in front of the logical name goes away with it; the rest of the text stays.
        UNIT_ASSERT_VALUES_EQUAL(bindings->Render("`/Root/__ydb_bind/0` AS a, __ydb_bind/0.v, \"/Root/__ydb_bind/1\", __ydb_bind/10"),
            "`/Root/_temp/_pool_17` AS a, /Root/_temp/_pool_17.v, \"/Root/other/t\", __ydb_bind/10");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Render("no bindings"), "no bindings");
    }

    Y_UNIT_TEST(RejectsBadInput) {
        TString error;
        UNIT_ASSERT(!TTableBindings::Parse("[]", error));
        UNIT_ASSERT(!TTableBindings::Parse("{}", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"__ydb_bind/0":1})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"__ydb_bind/0":""})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"__ydb_bind/0":"_temp/_pool_1"})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"tmp/0":"/Root/_temp/_pool_1"})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"__ydb_bind/":"/Root/_temp/_pool_1"})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"__ydb_bind/a-b":"/Root/_temp/_pool_1"})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"__ydb_bind/0":"/Root/__ydb_bind/1"})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"__ydb_bind/0":"/Root/_temp/_pool_1","__ydb_bind/1":"/Root/_temp/_pool_1/"})", error));
        UNIT_ASSERT(!TTableBindings::Parse(TString(TTableBindings::MaxBytes + 1, ' '), error));
        UNIT_ASSERT(!error.empty());
    }

    Y_UNIT_TEST(ExtractsPragma) {
        const TString value = R"({"__ydb_bind/0":"/Root/_temp/_pool_17"})";
        const TString text = "PRAGMA ydb.TableBindings = '" + value + "';\nPRAGMA TablePathPrefix = \"/Root\";\nSELECT 1";
        const auto extracted = TTableBindings::ExtractPragmaValue(text);
        UNIT_ASSERT(extracted);
        UNIT_ASSERT_VALUES_EQUAL(*extracted, value);
        UNIT_ASSERT_VALUES_EQUAL(TTableBindings::StripFirstLine(text), "PRAGMA TablePathPrefix = \"/Root\";\nSELECT 1");
        UNIT_ASSERT(TTableBindings::ExtractPragmaValue("  pragma YDB.tablebindings='{}' ;\n"));
        UNIT_ASSERT(!TTableBindings::ExtractPragmaValue("PRAGMA TablePathPrefix = \"/Root\";\nPRAGMA ydb.TableBindings = '{}';"));
        UNIT_ASSERT(!TTableBindings::ExtractPragmaValue("PRAGMA ydb.TableBindings = '{}'; SELECT 1\n"));
        UNIT_ASSERT(!TTableBindings::ExtractPragmaValue("PRAGMA ydb.TableBindings = \"{}\";\n"));
        UNIT_ASSERT(!TTableBindings::ExtractPragmaValue("PRAGMA ydb.TableBindings = '{\\'}';\n"));
        UNIT_ASSERT(!TTableBindings::ExtractPragmaValue("SELECT 1"));
        UNIT_ASSERT_VALUES_EQUAL(TTableBindings::StripFirstLine("SELECT 1"), "");
    }
}

} // namespace NKikimr::NKqp
