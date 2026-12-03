#include <ydb/library/yql/sql_row_program/sql_program.h>

#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/yexception.h>

namespace NKikimr::NSqlRowProgram {

Y_UNIT_TEST_SUITE(SqlRowProgram) {
    Y_UNIT_TEST(ReusesTypedProgram) {
        const TVector<TSqlColumn> input = {
            {"z", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}},
            {"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), false, {}},
        };
        const TVector<TSqlColumn> output = {
            {"value", NScheme::TTypeInfo(NScheme::NTypeIds::Int64), false, {}},
            {"echo", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}},
        };
        auto compiled = CompileSqlProgram("SELECT CAST(a+z AS Int64) AS value,z AS echo FROM Input;", input, output);
        UNIT_ASSERT_C(compiled.Program, compiled.Issues.ToString());
        UNIT_ASSERT(compiled.Issues.Empty());
        const i32 z = 7, a = 5;
        for (const bool null : {false, true, false}) {
            const TVector<TCell> cells = {TCell::Make(z), null ? TCell() : TCell::Make(a)};
            const TSerializedCellVec result(compiled.Program->Evaluate(cells));
            UNIT_ASSERT_VALUES_EQUAL(result.GetCells().size(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetCells()[0].IsNull(), null);
            if (!null) {
                UNIT_ASSERT_VALUES_EQUAL(result.GetCells()[0].AsValue<i64>(), 12);
            }
            UNIT_ASSERT_VALUES_EQUAL(result.GetCells()[1].AsValue<i32>(), z);
        }
        for (const TString sql : {"SELECT missing AS value,z AS echo FROM Input;", "SELECT ( FROM Input;"}) {
            auto failed = CompileSqlProgram(sql, input, output);
            UNIT_ASSERT(!failed.Program);
            UNIT_ASSERT_C(!failed.Issues.Empty(), sql);
        }
        auto constant = CompileSqlProgram("SELECT 42 AS echo FROM Input;", input,
            TVector<TSqlColumn>{{"echo", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}}});
        UNIT_ASSERT_C(constant.Program, constant.Issues.ToString());
        for (int i = 0; i < 3; ++i) {
            const TSerializedCellVec result(constant.Program->Evaluate(TVector<TCell>{TCell::Make(z), TCell()}));
            UNIT_ASSERT_VALUES_EQUAL(result.GetCells().at(0).AsValue<i32>(), 42);
        }
    }

    Y_UNIT_TEST(RespectsInSemantics) {
        const TVector<TSqlColumn> input = {{"k", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}}};
        const TVector<TSqlColumn> output = {{"g", NScheme::TTypeInfo(NScheme::NTypeIds::Bool), false, {}}};
        for (const bool ansi : {false, true}) {
            auto compiled = CompileSqlProgram("SELECT k IN (2, 3, NULL) AS g FROM Input;", input, output, ansi);
            UNIT_ASSERT_C(compiled.Program, compiled.Issues.ToString());
            const i32 miss = 1;
            const i32 hit = 2;
            const TSerializedCellVec missing(compiled.Program->Evaluate(TVector<TCell>{TCell::Make(miss)}));
            const TSerializedCellVec present(compiled.Program->Evaluate(TVector<TCell>{TCell::Make(hit)}));
            UNIT_ASSERT_VALUES_EQUAL(missing.GetCells().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(present.GetCells().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(missing.GetCells()[0].IsNull(), ansi);
            if (!ansi) {
                UNIT_ASSERT(!missing.GetCells()[0].AsValue<bool>());
            }
            UNIT_ASSERT(!present.GetCells()[0].IsNull());
            UNIT_ASSERT(present.GetCells()[0].AsValue<bool>());
        }
    }

    Y_UNIT_TEST(RejectsInvalidSchemasAndInputRows) {
        const TSqlColumn column{"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}};
        const TVector<TSqlColumn> schema = {column};
        constexpr TStringBuf sql = "SELECT a FROM Input;";
        auto missingOutput = CompileSqlProgram(TString(sql), schema, {});
        UNIT_ASSERT(!missingOutput.Program);
        UNIT_ASSERT_STRING_CONTAINS(missingOutput.Issues.ToString(), "requires an output schema");
        auto duplicateInput = CompileSqlProgram(TString(sql), TVector<TSqlColumn>{column, column}, schema);
        UNIT_ASSERT(!duplicateInput.Program);
        UNIT_ASSERT_STRING_CONTAINS(duplicateInput.Issues.ToString(), "Duplicate SQL schema column");
        auto duplicateOutput = CompileSqlProgram(TString(sql), schema, TVector<TSqlColumn>{column, column});
        UNIT_ASSERT(!duplicateOutput.Program);
        UNIT_ASSERT_STRING_CONTAINS(duplicateOutput.Issues.ToString(), "Duplicate SQL schema column");

        auto compiled = CompileSqlProgram(TString(sql), schema, schema);
        UNIT_ASSERT_C(compiled.Program, compiled.Issues.ToString());
        UNIT_ASSERT_EXCEPTION_CONTAINS(compiled.Program->Evaluate({}), yexception, "does not match its schema");
        UNIT_ASSERT_EXCEPTION_CONTAINS(compiled.Program->Evaluate(TVector<TCell>{TCell()}), yexception, "must be non-NULL");
        const i32 value = 42;
        const TSerializedCellVec row(compiled.Program->Evaluate(TVector<TCell>{TCell::Make(value)}));
        UNIT_ASSERT_VALUES_EQUAL(row.GetCells().at(0).AsValue<i32>(), value);
    }

    Y_UNIT_TEST(RequiresExactlyOneOutputRow) {
        const TVector<TSqlColumn> schema = {{"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}}};
        const i32 value = 5;
        const TVector<TCell> input = {TCell::Make(value)};
        for (const TString sql : {
            "SELECT a FROM Input WHERE a = 0;",
            "SELECT a FROM (SELECT AsList(a,a) AS a FROM Input) FLATTEN LIST BY a;",
        }) {
            auto compiled = CompileSqlProgram(sql, schema, schema);
            UNIT_ASSERT_C(compiled.Program, compiled.Issues.ToString());
            UNIT_ASSERT_EXCEPTION_CONTAINS(compiled.Program->Evaluate(input), yexception, "must produce exactly one row");
        }
    }

    Y_UNIT_TEST(PgTypmodCoercionFailureAndCleanup) {
        const auto* numeric = NPg::TypeDescFromPgTypeName("pgnumeric");
        UNIT_ASSERT(numeric);
        const NScheme::TTypeInfo pgType(numeric);
        const TVector<TSqlColumn> input = {{"n", pgType, false, {}}};
        const TString sql = "SELECT n AS amount FROM Input;";
        const auto makeProgram = [&](TString typeMod) {
            auto compiled = CompileSqlProgram(sql, input, TVector<TSqlColumn>{{"amount", pgType, false, std::move(typeMod)}});
            UNIT_ASSERT_C(compiled.Program, compiled.Issues.ToString());
            return std::move(compiled.Program);
        };
        const auto evaluate = [&](ISqlProgram& program, const TString& text) {
            const auto value = NPg::PgNativeBinaryFromNativeText(text, numeric);
            UNIT_ASSERT_C(!value.Error, value.Error.GetOrElse(""));
            const TSerializedCellVec row(program.Evaluate(TVector<TCell>{TCell(value.Str.data(), value.Str.size())}));
            UNIT_ASSERT_VALUES_EQUAL(row.GetCells().size(), 1u);
            const auto result = NPg::PgNativeTextFromNativeBinary(row.GetCells()[0].AsBuf(), numeric);
            UNIT_ASSERT_C(!result.Error, result.Error.GetOrElse(""));
            return result.Str;
        };

        auto wide = makeProgram("5,2");
        UNIT_ASSERT_VALUES_EQUAL(evaluate(*wide, "123.45"), "123.45");
        auto narrow = makeProgram("3,1");
        UNIT_ASSERT_VALUES_EQUAL(evaluate(*narrow, "9.94"), "9.9");
        try {
            evaluate(*narrow, "123.45");
            UNIT_FAIL("numeric(3,1) must reject a value outside its precision");
        } catch (const yexception& error) {
            UNIT_ASSERT_STRING_CONTAINS(error.what(), "numeric field overflow");
            UNIT_ASSERT_STRING_CONTAINS(error.what(), "amount");
        }
        const TSerializedCellVec null(narrow->Evaluate(TVector<TCell>{TCell()}));
        UNIT_ASSERT(null.GetCells()[0].IsNull());
        UNIT_ASSERT_VALUES_EQUAL(evaluate(*narrow, "1.25"), "1.3");
        narrow.Reset();

        // Destroying a worker after a PostgreSQL coercion exception must release
        // its allocator and PG state, so a subsequent compile/evaluation succeeds.
        auto retry = makeProgram("5,2");
        UNIT_ASSERT_VALUES_EQUAL(evaluate(*retry, "123.45"), "123.45");
        auto invalid = CompileSqlProgram(sql, input, TVector<TSqlColumn>{{"amount", pgType, false, "0,0"}});
        UNIT_ASSERT(!invalid.Program);
        UNIT_ASSERT_STRING_CONTAINS(invalid.Issues.ToString(), "precision");
    }
}

}
