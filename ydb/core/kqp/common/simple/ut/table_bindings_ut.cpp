#include <ydb/core/kqp/common/simple/table_bindings.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(TableBindings) {
    Y_UNIT_TEST(ParsesAndResolves) {
        TString error;
        const auto bindings = TTableBindings::Parse(R"({"tables":{"__ydb_bind/1":"/Root/other/t","__ydb_bind/0":"/Root/fdw/_temp/_pool_17"},"version":1})", error);
        UNIT_ASSERT_C(bindings, error);
        UNIT_ASSERT_VALUES_EQUAL(bindings->Size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(*bindings->FindPhysical("__ydb_bind/0"), "/Root/fdw/_temp/_pool_17");
        // The binding replaces the prefix the translator added; anything under the table follows.
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/__ydb_bind/0"), "/Root/fdw/_temp/_pool_17");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/__ydb_bind/1"), "/Root/other/t");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/__ydb_bind/0/by_v/indexImplTable"), "/Root/fdw/_temp/_pool_17/by_v/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("__ydb_bind/1/by_v/indexImplTable"), "/Root/other/t/by_v/indexImplTable");
        // Unknown names, longer names and names glued to another component stay as they are.
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/__ydb_bind/2"), "/Root/fdw/__ydb_bind/2");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/__ydb_bind/01"), "/Root/fdw/__ydb_bind/01");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/x__ydb_bind/0"), "/Root/fdw/x__ydb_bind/0");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/foo-__ydb_bind/0"), "/Root/fdw/foo-__ydb_bind/0");
        UNIT_ASSERT(!bindings->IsBound("/Root/fdw/foo-__ydb_bind/0"));
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/fdw/_temp/_pool_17"), "/Root/fdw/_temp/_pool_17");
        UNIT_ASSERT(bindings->IsBound("__ydb_bind/0"));
        UNIT_ASSERT(bindings->IsBound("/Root/__ydb_bind/0/by_v/indexImplTable"));
        UNIT_ASSERT(!bindings->IsBound("__ydb_bind/5"));
        UNIT_ASSERT_VALUES_EQUAL(bindings->ToJson(), R"({"version":1,"tables":{"__ydb_bind/0":"/Root/fdw/_temp/_pool_17","__ydb_bind/1":"/Root/other/t"}})");
    }

    Y_UNIT_TEST(RendersText) {
        TString error;
        const auto bindings = TTableBindings::Parse(R"({"version":1,"tables":{"__ydb_bind/0":"/Root/_temp/_pool_17","__ydb_bind/1":"/Root/other/t"}})", error);
        UNIT_ASSERT_C(bindings, error);
        // The directory in front of the logical name goes away with it; the rest of the text stays.
        UNIT_ASSERT_VALUES_EQUAL(bindings->Render("`/Root/__ydb_bind/0` AS a, __ydb_bind/0.v, \"/Root/__ydb_bind/1\", __ydb_bind/10"),
            "`/Root/_temp/_pool_17` AS a, /Root/_temp/_pool_17.v, \"/Root/other/t\", __ydb_bind/10");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Render("no bindings"), "no bindings");
        // JSON text escapes the slashes; the replacement follows the spelling of the text.
        UNIT_ASSERT_VALUES_EQUAL(bindings->Render(R"({"Table":"__ydb_bind\/1","Path":"\/Root\/__ydb_bind\/0","Tables":["__ydb_bind\/10"]})"),
            R"({"Table":"\/Root\/other\/t","Path":"\/Root\/_temp\/_pool_17","Tables":["__ydb_bind\/10"]})");
    }

    Y_UNIT_TEST(RejectsBadInput) {
        TString error;
        auto tables = [](TStringBuf entries) {
            return TString::Join(R"({"version":1,"tables":{)", entries, "}}");
        };
        UNIT_ASSERT(!TTableBindings::Parse("[]", error));
        UNIT_ASSERT(!TTableBindings::Parse("{}", error));
        // The envelope: version 1, the tables object, nothing else.
        UNIT_ASSERT(!TTableBindings::Parse(R"({"tables":{"__ydb_bind/0":"/Root/_temp/_pool_1"}})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"version":2,"tables":{"__ydb_bind/0":"/Root/_temp/_pool_1"}})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"version":"1","tables":{"__ydb_bind/0":"/Root/_temp/_pool_1"}})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"version":1})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"version":1,"tables":[]})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"version":1,"tables":{}})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"version":1,"tables":{"__ydb_bind/0":"/Root/_temp/_pool_1"},"extra":1})", error));
        UNIT_ASSERT(!TTableBindings::Parse(R"({"__ydb_bind/0":"/Root/_temp/_pool_1"})", error));
        // The entries.
        UNIT_ASSERT(!TTableBindings::Parse(tables(R"("__ydb_bind/0":1)"), error));
        UNIT_ASSERT(!TTableBindings::Parse(tables(R"("__ydb_bind/0":"")"), error));
        UNIT_ASSERT(!TTableBindings::Parse(tables(R"("__ydb_bind/0":"_temp/_pool_1")"), error));
        UNIT_ASSERT(!TTableBindings::Parse(tables(R"("tmp/0":"/Root/_temp/_pool_1")"), error));
        UNIT_ASSERT(!TTableBindings::Parse(tables(R"("__ydb_bind/":"/Root/_temp/_pool_1")"), error));
        UNIT_ASSERT(!TTableBindings::Parse(tables(R"("__ydb_bind/a+b":"/Root/_temp/_pool_1")"), error));
        UNIT_ASSERT(!TTableBindings::Parse(tables(R"("__ydb_bind/0":"/Root/__ydb_bind/1")"), error));
        UNIT_ASSERT(!TTableBindings::Parse(TString(TTableBindings::MaxBytes + 1, ' '), error));
        UNIT_ASSERT(!error.empty());
        UNIT_ASSERT_C(TTableBindings::Parse(tables(R"("__ydb_bind/0_9f2c1a7e":"/Root/_temp/_pool_1")"), error), error);
    }

    Y_UNIT_TEST(Base64UrlAliasesForSameTable) {
        TString error;
        const TString payload = R"({"version":1,"tables":{"__ydb_bind/0_a-b_":"/Root/t","__ydb_bind/1_a-b_":"/Root/t"}})";
        const auto bindings = TTableBindings::Parse(payload, error);
        UNIT_ASSERT_C(bindings, error);
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("__ydb_bind/0_a-b_"), "/Root/t");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Render("__ydb_bind/1_a-b_.v"), "/Root/t.v");
    }
}

} // namespace NKikimr::NKqp
