#include <ydb/library/generated_columns/row_program.h>

#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_program_builder.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/yexception.h>

namespace NKikimr::NGeneratedColumns {
namespace {

using namespace NMiniKQL;

struct TFixture {
    TIntrusivePtr<IFunctionRegistry> Registry = CreateFunctionRegistry(CreateBuiltinRegistry());

    template <typename TBuild>
    TString MakeProgram(const TRowColumn& input, TBuild build) {
        TScopedAlloc alloc(__LOCATION__);
        TTypeEnvironment env(alloc);
        TProgramBuilder builder(env, *Registry);
        auto* type = TDataType::Create(input.Type.GetTypeId(), env);
        const std::pair<TString, TType*> member(input.Name, type);
        auto row = builder.Arg(TStructType::Create(&member, 1, env));
        return SerializeRowProgram(row, build(builder, builder.Member(row, input.Name)), env);
    }
};

}

Y_UNIT_TEST_SUITE(GeneratedRowProgram) {
    Y_UNIT_TEST(ReusesRowGraph) {
        TFixture fixture;
        const TRowColumn input{"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}};
        const auto program = fixture.MakeProgram(input, [](TProgramBuilder& builder, TRuntimeNode value) {
            return builder.Add(value, builder.NewDataLiteral<i32>(1));
        });
        auto worker = PrepareRowProgram(program, {&input, 1}, input, *fixture.Registry);
        UNIT_ASSERT_C(worker.Program, worker.Issues.ToString());

        for (const i32 value : {42, 0, -5}) {
            const TCell cell = TCell::Make(value);
            const TSerializedCellVec generated(worker.Program->Evaluate({&cell, 1}));
            UNIT_ASSERT_VALUES_EQUAL(generated.GetCells().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(generated.GetCells().front().AsValue<i32>(), value + 1);
        }
    }

    Y_UNIT_TEST(ChecksMemoryLimitWhilePreparingGraph) {
        TFixture fixture;
        const TRowColumn column{"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}};
        const auto program = fixture.MakeProgram(column, [](TProgramBuilder&, TRuntimeNode value) { return value; });
        auto worker = PrepareRowProgram(program, {&column, 1}, column, *fixture.Registry, 1);
        UNIT_ASSERT(!worker.Program);
        UNIT_ASSERT_STRING_CONTAINS(worker.Issues.ToString(), "memory limit");
    }

    Y_UNIT_TEST(ChecksMemoryLimitWhileEvaluatingRow) {
        TFixture fixture;
        const TRowColumn column{"a", NScheme::TTypeInfo(NScheme::NTypeIds::String), true, {}};
        const auto program = fixture.MakeProgram(column, [](TProgramBuilder&, TRuntimeNode value) { return value; });
        auto worker = PrepareRowProgram(program, {&column, 1}, column, *fixture.Registry, 1024 * 1024);
        UNIT_ASSERT_C(worker.Program, worker.Issues.ToString());

        const TString large(2 * 1024 * 1024, 'x');
        const TCell largeCell(large.data(), large.size());
        UNIT_ASSERT_EXCEPTION(worker.Program->Evaluate({&largeCell, 1}), TMemoryLimitExceededException);
    }

    Y_UNIT_TEST(RejectsDifferentInputAndOutputTypes) {
        TFixture fixture;
        const TRowColumn column{"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}};
        const TRowColumn wrong{"a", NScheme::TTypeInfo(NScheme::NTypeIds::String), true, {}};
        const auto program = fixture.MakeProgram(column, [](TProgramBuilder&, TRuntimeNode value) { return value; });

        auto wrongInput = PrepareRowProgram(program, {&wrong, 1}, column, *fixture.Registry);
        UNIT_ASSERT(!wrongInput.Program);
        UNIT_ASSERT_STRING_CONTAINS(wrongInput.Issues.ToString(), "input type");
        auto wrongOutput = PrepareRowProgram(program, {&column, 1}, wrong, *fixture.Registry);
        UNIT_ASSERT(!wrongOutput.Program);
        UNIT_ASSERT_STRING_CONTAINS(wrongOutput.Issues.ToString(), "output type");
    }
}

}
