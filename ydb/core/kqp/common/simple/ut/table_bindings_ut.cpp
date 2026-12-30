#include <ydb/core/kqp/common/simple/table_bindings.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(TableBindings) {
    Y_UNIT_TEST(ParsesAndResolves) {
        TString error;
        const auto bindings = TTableBindings::Parse(R"({"tables":{"__ydb_bind/1":"/Root//other/t/","__ydb_bind/0":"/Root/pool/_temp/_pool_17"},"version":1})", error);
        UNIT_ASSERT_C(bindings, error);
        // The binding replaces the prefix the translator added; anything under the table follows.
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/pool/__ydb_bind/0"), "/Root/pool/_temp/_pool_17");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/pool/__ydb_bind/1"), "/Root/other/t");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/pool/__ydb_bind/0/by_v/indexImplTable"), "/Root/pool/_temp/_pool_17/by_v/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("__ydb_bind/1/by_v/indexImplTable"), "/Root/other/t/by_v/indexImplTable");
        // Unknown names, longer names and names glued to another component stay as they are.
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/pool/__ydb_bind/2"), "/Root/pool/__ydb_bind/2");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/pool/__ydb_bind/01"), "/Root/pool/__ydb_bind/01");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/pool/foo-__ydb_bind/0"), "/Root/pool/foo-__ydb_bind/0");
        UNIT_ASSERT(!bindings->IsBound("/Root/pool/foo-__ydb_bind/0"));
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("/Root/pool/_temp/_pool_17"), "/Root/pool/_temp/_pool_17");
        UNIT_ASSERT(bindings->IsBound("__ydb_bind/0"));
        UNIT_ASSERT(bindings->IsBound("/Root/__ydb_bind/0/by_v/indexImplTable"));
        UNIT_ASSERT(!bindings->IsBound("__ydb_bind/5"));
        UNIT_ASSERT(!bindings->IsBound("__ydb_bind/0.v"));
        const auto quoted = TTableBindings::Parse(R"({"version":1,"tables":{"__ydb_bind/0":"/Root/a`b\\c"}})", error);
        UNIT_ASSERT_C(quoted, error);
        UNIT_ASSERT_VALUES_EQUAL(quoted->Resolve("__ydb_bind/0"), R"(/Root/a`b\c)");
    }

    Y_UNIT_TEST(RejectsBadInput) {
        TString error;
        auto tables = [](TStringBuf entries) {
            return TString::Join(R"({"version":1,"tables":{)", entries, "}}");
        };
        UNIT_ASSERT(!TTableBindings::Parse("[]", error));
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
        UNIT_ASSERT(!error.empty());
    }

    Y_UNIT_TEST(Limits) {
        TString error;
        const TString json = R"({"version":1,"tables":{"__ydb_bind/0":"/Root/a","__ydb_bind/1":"/Root/b"}})";
        TTableBindings::TLimits limits;
        UNIT_ASSERT_VALUES_EQUAL(limits.GetMaxBytes(), 16 * 1024);
        UNIT_ASSERT_VALUES_EQUAL(limits.GetMaxEntries(), 256);
        limits.SetMaxEntries(2);
        limits.SetMaxBytes(json.size());
        UNIT_ASSERT_C(TTableBindings::Parse(json, error, limits), error);
        UNIT_ASSERT(!TTableBindings::Parse(json + " ", error, limits));
        UNIT_ASSERT_STRING_CONTAINS(error, "bytes");
        limits.SetMaxEntries(1);
        UNIT_ASSERT(!TTableBindings::Parse(json, error, limits));
        UNIT_ASSERT_STRING_CONTAINS(error, "entry limit of 1");
    }

    Y_UNIT_TEST(Base64UrlAliasesForSameTable) {
        TString error;
        const TString payload = R"({"version":1,"tables":{"__ydb_bind/0_a-b_":"/Root/t","__ydb_bind/1_a-b_":"/Root/t"}})";
        const auto bindings = TTableBindings::Parse(payload, error);
        UNIT_ASSERT_C(bindings, error);
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("__ydb_bind/0_a-b_"), "/Root/t");
        UNIT_ASSERT_VALUES_EQUAL(bindings->Resolve("__ydb_bind/1_a-b_"), "/Root/t");
    }
}

} // namespace NKikimr::NKqp
