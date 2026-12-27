#include <library/cpp/testing/unittest/registar.h>

#include <ydb/public/lib/idx_test/idx_test_checker.h>

#include <util/generic/hash.h>
#include <util/generic/yexception.h>

namespace NIdxTest::NDetail {
namespace {

using namespace NYdb;

struct TTestRow {
    i32 Id;
    std::optional<i32> U;
    std::optional<i32> Cover;
};

void Check(const TVector<TTestRow>& base, const TVector<TTestRow>& index,
           IChecker::EIndexScope scope = IChecker::EIndexScope::All, bool async = false) {
    NTable::TTableBuilder builder;
    builder.AddNonNullableColumn("tenant", EPrimitiveType::Int32)
        .AddNonNullableColumn("id", EPrimitiveType::Int32)
        .AddNullableColumn("u", EPrimitiveType::Int32)
        .AddNullableColumn("c", EPrimitiveType::Int32)
        .SetPrimaryKeyColumns({"tenant", "id"});
    if (async) {
        builder.AddAsyncSecondaryIndex("idx", {"u", "tenant"}, {"c"});
    } else {
        builder.AddUniqueSecondaryIndex("idx", {"u", "tenant"}, {"c"});
    }

    CheckIndexes("/T", builder.Build(), scope, [&](const TString& path, const TColumns& columns, const TConsumeRow& consume) {
        const bool main = path == "/T";
        UNIT_ASSERT(main || path == "/T/idx/indexImplTable");
        for (const auto& data : main ? base : index) {
            // The index exposes optional PK components even for NOT NULL base columns.
            const THashMap<std::string, std::optional<i32>> values{
                {"id", data.Id}, {"tenant", 1}, {"u", data.U}, {"c", data.Cover}};
            TRow row;
            for (const auto& column : columns) {
                const auto value = values.at(column);
                row.push_back(main && (column == "id" || column == "tenant")
                    ? TValueBuilder().Int32(*value).Build() : TValueBuilder().OptionalInt32(value).Build());
            }
            consume(row);
        }
    });
}

} // namespace

Y_UNIT_TEST_SUITE(IdxTestChecker) {
    Y_UNIT_TEST(MissingAndStaleRows) {
        const TVector<TTestRow> base{{1, 10, 20}, {2, 11, 21}};
        UNIT_ASSERT_EXCEPTION_CONTAINS(Check(base, {{1, 10, 20}}), yexception, "has 1 rows");
        UNIT_ASSERT_EXCEPTION_CONTAINS(Check(base, {{1, 10, 20}, {3, 11, 21}}), yexception, "unknown key");
        // The row count still matches when a stale entry masks a missing PK.
        UNIT_ASSERT_EXCEPTION_CONTAINS(Check(base, {{1, 10, 20}, {1, 11, 21}}), yexception, "duplicate primary key");
    }

    Y_UNIT_TEST(KeyAndCoverMismatch) {
        const TVector<TTestRow> base{{1, 10, 20}};
        UNIT_ASSERT_EXCEPTION_CONTAINS(Check(base, {{1, 11, 20}}), yexception, "column u");
        UNIT_ASSERT_EXCEPTION_CONTAINS(Check(base, {{1, 10, 21}}), yexception, "column c");
        UNIT_ASSERT_EXCEPTION_CONTAINS(Check(base, {{1, 10, std::nullopt}}), yexception, "column c");
        UNIT_ASSERT_EXCEPTION_CONTAINS(Check({{1, 10, std::nullopt}}, base), yexception, "column c");
    }

    Y_UNIT_TEST(UniqueIgnoresCoverAndAppendedPk) {
        const TVector<TTestRow> collision{{1, 10, 20}, {2, 10, 21}};
        UNIT_ASSERT_EXCEPTION_CONTAINS(Check(collision, collision), yexception, "duplicate unique key");
        const TVector<TTestRow> nullable{{1, std::nullopt, 20}, {2, std::nullopt, std::nullopt}};
        Check(nullable, {nullable.back(), nullable.front()});
    }

    Y_UNIT_TEST(AsyncIndexIsCheckedByDefault) {
        const TVector<TTestRow> base{{1, 10, 20}};
        UNIT_ASSERT_EXCEPTION_CONTAINS(Check(base, {{1, 10, 21}}, IChecker::EIndexScope::All, true),
            yexception, "column c");
        UNIT_ASSERT_EXCEPTION_CONTAINS(Check(base, base, IChecker::EIndexScope::Synchronous, true),
            yexception, "No matching secondary indexes");
    }

    Y_UNIT_TEST(AllowEmptyStillChecksNewSynchronousIndexes) {
        const TVector<TTestRow> base{{1, 10, 20}};
        const auto scope = IChecker::EIndexScope::SynchronousAllowEmpty;
        // An async-only schema has nothing to check. A new synchronous index
        // must be checked, even if the workload itself built no indexes.
        Check(base, {}, scope, true);
        UNIT_ASSERT_EXCEPTION_CONTAINS(Check(base, {{1, 10, 21}}, scope), yexception, "column c");
    }
}

} // namespace NIdxTest::NDetail
