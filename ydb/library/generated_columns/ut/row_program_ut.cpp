#include <ydb/library/generated_columns/row_program.h>

#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_program_builder.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/yexception.h>

#include <future>

namespace NKikimr::NGeneratedColumns {
namespace {

using namespace NMiniKQL;

struct TFixture {
    TIntrusivePtr<IFunctionRegistry> Registry = CreateFunctionRegistry(CreateBuiltinRegistry());

    template <typename TBuild>
    TString MakeProgram(TConstArrayRef<TRowColumn> inputs, TBuild build) {
        TScopedAlloc alloc(__LOCATION__);
        TTypeEnvironment env(alloc);
        TProgramBuilder builder(env, *Registry);

        TVector<std::pair<TString, TType*>> members;
        for (const auto& input : inputs) {
            TType* type = TDataType::Create(input.Type.GetTypeId(), env);
            if (!input.NotNull) {
                type = TOptionalType::Create(type, env);
            }
            members.emplace_back(input.Name, type);
        }
        SortBy(members, [](const auto& member) -> const TString& { return member.first; });

        const auto row = builder.Arg(TStructType::Create(members.data(), members.size(), env));
        const auto result = build(builder, row);

        return SerializeRowProgram(row, result, env);
    }

    template <typename TBuild>
    TString MakeProgram(const TRowColumn& input, TBuild build) {
        return MakeProgram({&input, 1}, [&](TProgramBuilder& builder, TRuntimeNode row) {
            return build(builder, builder.Member(row, input.Name));
        });
    }

    TString MakeIdentityProgram(const TRowColumn& input) {
        return MakeProgram(input, [](TProgramBuilder&, TRuntimeNode value) {
            return value;
        });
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

        auto prepared = PrepareRowProgram(program, {&input, 1}, input, *fixture.Registry);
        UNIT_ASSERT_C(prepared.Program, prepared.Issues.ToString());

        for (const i32 value : {42, 0, -5}) {
            const TCell cell = TCell::Make(value);
            const TSerializedCellVec generated(prepared.Program->Evaluate({&cell, 1}).Serialized);

            UNIT_ASSERT_VALUES_EQUAL(generated.GetCells().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(generated.GetCells().front().AsValue<i32>(), value + 1);
        }
    }

    Y_UNIT_TEST(RejectsTruncatedProgram) {
        TFixture fixture;
        const TRowColumn column{"a", NScheme::TTypeInfo(NScheme::NTypeIds::Uint32), true, {}};
        const auto program = fixture.MakeIdentityProgram(column);
        for (size_t size = 0; size < program.size(); ++size) {
            auto result = PrepareRowProgram(TStringBuf(program).SubStr(0, size), {&column, 1}, column, *fixture.Registry);
            UNIT_ASSERT(!result.Program);
            UNIT_ASSERT(result.Issues.Size());
        }
    }

    Y_UNIT_TEST(ChecksMemoryLimitWhilePreparingGraph) {
        TFixture fixture;
        const TRowColumn column{"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}};
        const auto program = fixture.MakeIdentityProgram(column);

        auto prepared = PrepareRowProgram(program, {&column, 1}, column, *fixture.Registry, 1);
        UNIT_ASSERT(!prepared.Program);
        UNIT_ASSERT_STRING_CONTAINS(prepared.Issues.ToString(), "memory limit");
    }

    Y_UNIT_TEST(ChecksMemoryLimitWhileEvaluatingRow) {
        TFixture fixture;
        const TRowColumn column{"a", NScheme::TTypeInfo(NScheme::NTypeIds::String), true, {}};
        const auto program = fixture.MakeIdentityProgram(column);

        auto prepared = PrepareRowProgram(program, {&column, 1}, column, *fixture.Registry, 1024 * 1024);
        UNIT_ASSERT_C(prepared.Program, prepared.Issues.ToString());

        const TString large(2 * 1024 * 1024, 'x');
        const TCell largeCell(large.data(), large.size());

        UNIT_ASSERT_EXCEPTION(prepared.Program->Evaluate({&largeCell, 1}), TMemoryLimitExceededException);
    }

    Y_UNIT_TEST(RecoversAfterMemoryLimitWhileCopyingSecondCell) {
        TFixture fixture;
        const NScheme::TTypeInfo stringType(NScheme::NTypeIds::String);
        const TRowColumn inputs[] = {{"a", stringType, true, {}}, {"b", stringType, true, {}}};
        const TRowColumn output{"n", NScheme::TTypeInfo(NScheme::NTypeIds::Uint32), true, {}};
        const auto program = fixture.MakeProgram(inputs, [](TProgramBuilder& builder, TRuntimeNode row) {
            const auto a = builder.Member(row, "a");
            const auto b = builder.Member(row, "b");
            return builder.Add(builder.Size(a), builder.Size(b));
        });

        constexpr ui32 largeSize = 2 * 1024 * 1024;
        constexpr ui64 memoryLimit = 3 * 1024 * 1024;
        const auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TAlignedPagePoolCounters poolCounters(counters, "generated_column_test");
        auto prepared = PrepareRowProgram(program, inputs, output, *fixture.Registry, memoryLimit, &poolCounters);
        UNIT_ASSERT_C(prepared.Program, prepared.Issues.ToString());

        const TString large(largeSize, 'x');
        const TCell largeCell(large.data(), large.size());
        const TCell validRow[] = {largeCell, TCell("x", 1)};
        const TCell oversizedRow[] = {largeCell, largeCell};
        const auto checkValidRow = [&] {
            const TSerializedCellVec result(prepared.Program->Evaluate(validRow).Serialized);
            UNIT_ASSERT_VALUES_EQUAL(result.GetCells().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetCells().front().AsValue<ui32>(), largeSize + 1);
        };

        checkValidRow();
        UNIT_ASSERT_EXCEPTION(prepared.Program->Evaluate(oversizedRow), TMemoryLimitExceededException);
        checkValidRow();

        prepared.Program.reset();
        UNIT_ASSERT_VALUES_EQUAL(poolCounters.TotalBytesAllocatedCntr->Val(), 0);
    }

    Y_UNIT_TEST(RecoversAfterMemoryLimitWhileComputingExpression) {
        TFixture fixture;
        const TRowColumn input{"s", NScheme::TTypeInfo(NScheme::NTypeIds::String), true, {}};
        const TRowColumn output{"n", NScheme::TTypeInfo(NScheme::NTypeIds::Uint32), true, {}};
        const auto size = fixture.MakeProgram(input, [](TProgramBuilder& builder, TRuntimeNode value) {
            return builder.Size(value);
        });
        const auto concatSize = fixture.MakeProgram(input, [](TProgramBuilder& builder, TRuntimeNode value) {
            return builder.Size(builder.Concat(value, value));
        });

        constexpr ui32 largeSize = 2 * 1024 * 1024;
        constexpr ui64 memoryLimit = 3 * 1024 * 1024;
        auto preparedSize = PrepareRowProgram(size, {&input, 1}, output, *fixture.Registry, memoryLimit);
        UNIT_ASSERT_C(preparedSize.Program, preparedSize.Issues.ToString());
        auto preparedConcatSize = PrepareRowProgram(concatSize, {&input, 1}, output, *fixture.Registry, memoryLimit);
        UNIT_ASSERT_C(preparedConcatSize.Program, preparedConcatSize.Issues.ToString());

        const TString large(largeSize, 'x');
        const TCell largeCell(large.data(), large.size());
        const TSerializedCellVec length(preparedSize.Program->Evaluate({&largeCell, 1}).Serialized);
        UNIT_ASSERT_VALUES_EQUAL(length.GetCells().size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(length.GetCells().front().AsValue<ui32>(), largeSize);

        UNIT_ASSERT_EXCEPTION(preparedConcatSize.Program->Evaluate({&largeCell, 1}), TMemoryLimitExceededException);

        const TCell smallCell("abc", 3);
        const TSerializedCellVec doubledLength(preparedConcatSize.Program->Evaluate({&smallCell, 1}).Serialized);
        UNIT_ASSERT_VALUES_EQUAL(doubledLength.GetCells().size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(doubledLength.GetCells().front().AsValue<ui32>(), 6u);
    }

    Y_UNIT_TEST(ReleasesInputAndTracksPoolMemory) {
        TFixture fixture;
        const TRowColumn input{"s", NScheme::TTypeInfo(NScheme::NTypeIds::String), true, {}};
        const TRowColumn output{"n", NScheme::TTypeInfo(NScheme::NTypeIds::Uint32), true, {}};
        const auto program = fixture.MakeProgram(input, [](TProgramBuilder& builder, TRuntimeNode value) {
            return builder.Size(value);
        });

        const auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TAlignedPagePoolCounters poolCounters(counters, "generated_column_test");
        auto prepared = PrepareRowProgram(program, {&input, 1}, output, *fixture.Registry, ProgramMemoryLimit, &poolCounters);
        UNIT_ASSERT_C(prepared.Program, prepared.Issues.ToString());
        UNIT_ASSERT_GT(poolCounters.TotalBytesAllocatedCntr->Val(), 0);

        const TString large(16 * 1024 * 1024, 'x');
        const TCell cell(large.data(), large.size());

        const auto evaluate = [&] {
            TScopedAlloc callerAlloc(__LOCATION__);
            const TSerializedCellVec result(prepared.Program->Evaluate({&cell, 1}).Serialized);
            UNIT_ASSERT_VALUES_EQUAL(result.GetCells().front().AsValue<ui32>(), large.size());
            UNIT_ASSERT_LT(poolCounters.TotalBytesAllocatedCntr->Val(), static_cast<i64>(large.size()));
        };
        std::async(std::launch::async, evaluate).get();
        evaluate();

        prepared.Program.reset();
        UNIT_ASSERT_VALUES_EQUAL(poolCounters.TotalBytesAllocatedCntr->Val(), 0);
    }

    Y_UNIT_TEST(ReleasesCachedTupleBetweenRows) {
        TFixture fixture;
        const TRowColumn input{"s", NScheme::TTypeInfo(NScheme::NTypeIds::String), true, {}};
        const TRowColumn output{"n", NScheme::TTypeInfo(NScheme::NTypeIds::Uint32), true, {}};
        const auto program = fixture.MakeProgram(input, [](TProgramBuilder& builder, TRuntimeNode value) {
            return builder.Size(builder.Nth(builder.NewTuple({value}), 0));
        });

        constexpr size_t memoryLimit = 3 * 1024 * 1024;
        auto prepared = PrepareRowProgram(program, {&input, 1}, output, *fixture.Registry, memoryLimit);
        UNIT_ASSERT_C(prepared.Program, prepared.Issues.ToString());

        // Either row fits on its own. Retaining the first row exhausts the quota.
        constexpr size_t rowSize = 2 * 1024 * 1024;
        for (const size_t size : {rowSize, rowSize + 1}) {
            const TString value(size, 'x');
            const TCell cell(value.data(), value.size());
            const TSerializedCellVec result(prepared.Program->Evaluate({&cell, 1}).Serialized);

            UNIT_ASSERT_VALUES_EQUAL(result.GetCells().front().AsValue<ui32>(), size);
        }
    }

    Y_UNIT_TEST(BindsInputColumnsByName) {
        TFixture fixture;
        const NScheme::TTypeInfo intType(NScheme::NTypeIds::Int32);
        const TRowColumn inputs[] = {{"a", intType, true, {}}, {"b", intType, true, {}}};
        const TRowColumn output{"difference", intType, true, {}};
        const auto program = fixture.MakeProgram(inputs, [](TProgramBuilder& builder, TRuntimeNode row) {
            return builder.Sub(builder.Member(row, "a"), builder.Member(row, "b"));
        });

        const TRowColumn reversedInputs[] = {inputs[1], inputs[0]};
        auto prepared = PrepareRowProgram(program, reversedInputs, output, *fixture.Registry);
        UNIT_ASSERT_C(prepared.Program, prepared.Issues.ToString());

        const auto checkDifference = [&](i32 b, i32 a, i32 expected) {
            const TCell row[] = {TCell::Make(b), TCell::Make(a)};
            const TSerializedCellVec result(prepared.Program->Evaluate(row).Serialized);

            UNIT_ASSERT_VALUES_EQUAL(result.GetCells().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetCells().front().AsValue<i32>(), expected);
        };
        checkDifference(3, 11, 8);
        checkDifference(7, 2, -5);
    }

    Y_UNIT_TEST(OwnsSerializedNullableStringResults) {
        TFixture fixture;
        const TRowColumn input{"s", NScheme::TTypeInfo(NScheme::NTypeIds::String), false, {}};
        const auto program = fixture.MakeIdentityProgram(input);

        TString expected(4096, 'x');
        expected[expected.size() / 2] = '\0';
        expected.back() = 'z';

        TString serializedNullBefore;
        TString serializedEmpty;
        TString serializedBinary;
        TString serializedNullAfter;
        {
            auto prepared = PrepareRowProgram(program, {&input, 1}, input, *fixture.Registry);
            UNIT_ASSERT_C(prepared.Program, prepared.Issues.ToString());

            // The input has its own buffer, which goes out of scope before decoding.
            const TString source(expected.data(), expected.size());
            const char emptyBuffer = '\0';
            const TCell nullCell;
            const TCell emptyCell(&emptyBuffer, 0);
            const TCell binaryCell(source.data(), source.size());

            serializedNullBefore = prepared.Program->Evaluate({&nullCell, 1}).Serialized;
            const auto empty = prepared.Program->Evaluate({&emptyCell, 1});
            UNIT_ASSERT_VALUES_EQUAL(empty.CellBytes, 0u);
            serializedEmpty = empty.Serialized;

            const auto limit = TSerializedCellVec::SerializedSize({&binaryCell, 1});
            UNIT_ASSERT_EXCEPTION_CONTAINS(prepared.Program->Evaluate({&binaryCell, 1}, limit - 1), yexception, "result exceeds");
            auto binary = prepared.Program->Evaluate({&binaryCell, 1}, limit);
            UNIT_ASSERT_VALUES_EQUAL(binary.CellBytes, source.size());
            serializedBinary = std::move(binary.Serialized);
            serializedNullAfter = prepared.Program->Evaluate({&nullCell, 1}).Serialized;

            prepared.Program.reset();
        }

        const TSerializedCellVec results[] = {
            TSerializedCellVec(std::move(serializedNullBefore)),
            TSerializedCellVec(std::move(serializedEmpty)),
            TSerializedCellVec(std::move(serializedBinary)),
            TSerializedCellVec(std::move(serializedNullAfter)),
        };
        for (const auto& result : results) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetCells().size(), 1u);
        }

        UNIT_ASSERT(results[0].GetCells().front().IsNull());
        const auto& empty = results[1].GetCells().front();
        UNIT_ASSERT(!empty.IsNull());
        UNIT_ASSERT_VALUES_EQUAL(empty.Size(), 0u);

        const auto& binary = results[2].GetCells().front();
        UNIT_ASSERT(!binary.IsNull());
        UNIT_ASSERT_VALUES_EQUAL(binary.Size(), expected.size());
        UNIT_ASSERT_VALUES_EQUAL(binary.AsBuf(), TStringBuf(expected));
        UNIT_ASSERT(results[3].GetCells().front().IsNull());
    }

    Y_UNIT_TEST(RejectsDifferentInputAndOutputTypes) {
        TFixture fixture;
        const TRowColumn column{"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}};
        const TRowColumn wrong{"a", NScheme::TTypeInfo(NScheme::NTypeIds::String), true, {}};
        const auto program = fixture.MakeIdentityProgram(column);

        auto wrongInput = PrepareRowProgram(program, {&wrong, 1}, column, *fixture.Registry);
        UNIT_ASSERT(!wrongInput.Program);
        UNIT_ASSERT_STRING_CONTAINS(wrongInput.Issues.ToString(), "input type");

        auto wrongOutput = PrepareRowProgram(program, {&column, 1}, wrong, *fixture.Registry);
        UNIT_ASSERT(!wrongOutput.Program);
        UNIT_ASSERT_STRING_CONTAINS(wrongOutput.Issues.ToString(), "output type");
    }
}

}
