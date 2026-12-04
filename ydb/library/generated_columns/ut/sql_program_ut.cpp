#include <ydb/library/generated_columns/sql_program.h>

#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/yexception.h>

namespace NKikimr::NGeneratedColumns {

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

        auto compiled = CompileSqlProgram("SELECT CAST(a + z AS Int64) AS value, z AS echo FROM Input;", input, output);
        UNIT_ASSERT_C(compiled.Program, compiled.Issues.ToString());
        UNIT_ASSERT(compiled.Issues.Empty());

        const i32 z = 7;
        const i32 a = 5;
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
    }

    Y_UNIT_TEST(ReportsCompileErrors) {
        const TVector<TSqlColumn> schema = {{"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}}};
        for (const TString sql : {"SELECT missing AS a FROM Input;", "SELECT ( FROM Input;"}) {
            auto failed = CompileSqlProgram(sql, schema, schema);
            UNIT_ASSERT(!failed.Program);
            UNIT_ASSERT_C(!failed.Issues.Empty(), sql);
        }
    }

    Y_UNIT_TEST(EvaluatesConstantForEachInputRow) {
        const TVector<TSqlColumn> input = {
            {"z", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}},
            {"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), false, {}},
        };
        const TVector<TSqlColumn> output = {{"echo", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}}};
        auto compiled = CompileSqlProgram("SELECT 42 AS echo FROM Input;", input, output);
        UNIT_ASSERT_C(compiled.Program, compiled.Issues.ToString());

        for (const i32 z : {7, 0, -1}) {
            const TVector<TCell> cells = {TCell::Make(z), TCell()};
            const TSerializedCellVec result(compiled.Program->Evaluate(cells));
            UNIT_ASSERT_VALUES_EQUAL(result.GetCells().at(0).AsValue<i32>(), 42);
        }
    }

    Y_UNIT_TEST(RejectsInvalidSchemas) {
        const TSqlColumn column{"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}};
        const TVector<TSqlColumn> schema = {column};
        const TVector<TSqlColumn> duplicates = {column, column};
        const auto checkRejected = [](TConstArrayRef<TSqlColumn> input, TConstArrayRef<TSqlColumn> output, TStringBuf issue) {
            auto result = CompileSqlProgram("SELECT a FROM Input;", input, output);
            UNIT_ASSERT(!result.Program);
            UNIT_ASSERT_STRING_CONTAINS(result.Issues.ToString(), issue);
        };

        checkRejected(schema, {}, "requires an output schema");
        checkRejected(duplicates, schema, "Duplicate SQL schema column");
        checkRejected(schema, duplicates, "Duplicate SQL schema column");
    }

    Y_UNIT_TEST(RejectsInvalidInputRows) {
        const TVector<TSqlColumn> schema = {{"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}}};
        auto compiled = CompileSqlProgram("SELECT a FROM Input;", schema, schema);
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
            "SELECT a FROM (SELECT AsList(a, a) AS a FROM Input) FLATTEN LIST BY a;",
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
        const auto evaluateNumeric = [&](ISqlProgram& program, const TString& text) {
            const auto value = NPg::PgNativeBinaryFromNativeText(text, numeric);
            UNIT_ASSERT_C(!value.Error, value.Error.GetOrElse(""));
            const TCell cell(value.Str.data(), value.Str.size());
            const TSerializedCellVec row(program.Evaluate(TVector<TCell>{cell}));
            UNIT_ASSERT_VALUES_EQUAL(row.GetCells().size(), 1u);
            const auto result = NPg::PgNativeTextFromNativeBinary(row.GetCells()[0].AsBuf(), numeric);
            UNIT_ASSERT_C(!result.Error, result.Error.GetOrElse(""));
            return result.Str;
        };

        auto wide = makeProgram("5,2");
        UNIT_ASSERT_VALUES_EQUAL(evaluateNumeric(*wide, "123.45"), "123.45");

        auto narrow = makeProgram("3,1");
        UNIT_ASSERT_VALUES_EQUAL(evaluateNumeric(*narrow, "9.94"), "9.9");

        try {
            evaluateNumeric(*narrow, "123.45");
            UNIT_FAIL("numeric(3,1) must reject a value outside its precision");
        } catch (const yexception& error) {
            UNIT_ASSERT_STRING_CONTAINS(error.what(), "numeric field overflow");
            UNIT_ASSERT_STRING_CONTAINS(error.what(), "amount");
        }

        const TSerializedCellVec null(narrow->Evaluate(TVector<TCell>{TCell()}));
        UNIT_ASSERT(null.GetCells()[0].IsNull());
        UNIT_ASSERT_VALUES_EQUAL(evaluateNumeric(*narrow, "1.25"), "1.3");
        narrow.Reset();

        // Verify a new program runs after destroying the worker that threw.
        auto retry = makeProgram("5,2");
        UNIT_ASSERT_VALUES_EQUAL(evaluateNumeric(*retry, "123.45"), "123.45");
    }

    Y_UNIT_TEST(RejectsInvalidPgTypmod) {
        const auto* numeric = NPg::TypeDescFromPgTypeName("pgnumeric");
        UNIT_ASSERT(numeric);
        const NScheme::TTypeInfo pgType(numeric);
        const TVector<TSqlColumn> input = {{"n", pgType, false, {}}};
        const TVector<TSqlColumn> output = {{"amount", pgType, false, "0,0"}};

        auto invalid = CompileSqlProgram("SELECT n AS amount FROM Input;", input, output);
        UNIT_ASSERT(!invalid.Program);
        UNIT_ASSERT_STRING_CONTAINS(invalid.Issues.ToString(), "precision");
    }
}

}
