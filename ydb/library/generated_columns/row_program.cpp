#include "row_program.h"

#include <ydb/core/engine/minikql/minikql_engine_host.h>
#include <ydb/core/engine/mkql_keys.h>
#include <ydb/library/mkql_proto/mkql_proto.h>

#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/minikql/mkql_node_visitor.h>
#include <yql/essentials/parser/pg_wrapper/interface/comp_factory.h>
#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>
#include <yql/essentials/providers/common/comp_nodes/yql_factory.h>

#include <library/cpp/random_provider/random_provider.h>
#include <library/cpp/time_provider/time_provider.h>

#include <util/generic/hash_set.h>
#include <util/generic/ptr.h>
#include <util/generic/scope.h>
#include <util/string/builder.h>

namespace NKikimr::NGeneratedColumns {
namespace {

using namespace NMiniKQL;

TType* MakeValueType(NScheme::TTypeInfo type, const TTypeEnvironment& env) {
    switch (type.GetTypeId()) {
        case NScheme::NTypeIds::Pg:
            return TPgType::Create(NPg::PgTypeIdFromTypeDesc(type.GetPgTypeDesc()), env);
        case NScheme::NTypeIds::Decimal: {
            const auto decimal = type.GetDecimalType();
            return TDataDecimalType::Create(decimal.GetPrecision(), decimal.GetScale(), env);
        }
        default:
            return TDataType::Create(type.GetTypeId(), env);
    }
}

const TType* UnwrapOptional(const TType* type) {
    return type->IsOptional() ? AS_TYPE(TOptionalType, type)->GetItemType() : type;
}

TScopedAlloc& ConfigureAllocator(TScopedAlloc& alloc, ui64 memoryLimit) {
    alloc.SetLimit(memoryLimit);
    return alloc;
}

struct TRowProgramNodes {
    TRuntimeNode Argument;
    TRuntimeNode Result;
    ui32 LanguageVersion;
};

TRowProgramNodes DeserializeRowProgram(TStringBuf program, const TTypeEnvironment& env) {
    const auto* tuple = AS_VALUE(TTupleLiteral, DeserializeRuntimeNode(program, env));
    Y_ENSURE(tuple->GetValuesCount() == 3, "Invalid generated column program");

    const auto argument = tuple->GetValue(0);
    const auto result = tuple->GetValue(1);
    const auto* version = AS_VALUE(TDataLiteral, tuple->GetValue(2));
    Y_ENSURE(version->GetType()->GetSchemeType() == NUdf::TDataType<ui32>::Id,
        "Invalid generated program language version");
    const auto languageVersion = version->AsValue().Get<ui32>();

    AS_CALLABLE("Arg", argument);
    return {argument, result, languageVersion};
}

class TRowProgram final : public IRowProgram {
public:
    TRowProgram(TStringBuf program, TConstArrayRef<TRowColumn> input, const TRowColumn& output,
        const IFunctionRegistry& registry, ui64 memoryLimit, const TAlignedPagePoolCounters* counters,
        TIntrusivePtr<IRandomProvider> random, TIntrusivePtr<ITimeProvider> time)
        : Registry(const_cast<IFunctionRegistry*>(&registry))
        , Alloc(__LOCATION__, counters ? *counters : TAlignedPagePoolCounters{})
        , Env(ConfigureAllocator(Alloc, memoryLimit))
        , Random(std::move(random))
        , Time(std::move(time))
        , Input(input.begin(), input.end())
        , Output(output)
    {
        const auto nodes = DeserializeRowProgram(program, Env);
        PrepareInput(AS_TYPE(TStructType, nodes.Argument));
        ResultType = nodes.Result.GetStaticType();
        PrepareOutput(ResultType);
        PrepareGraph(nodes);

        Alloc.Release();
    }

    ~TRowProgram() override {
        // Graph and type destruction can release allocator-owned memory.
        Alloc.Acquire();
    }

    TRowProgramValue Evaluate(TConstArrayRef<TCell> cells, ui64 maxSerializedBytes) override {
        Y_ENSURE(cells.size() == Input.size(), "Generated column input row does not match its schema");

        TThrowingBindTerminator bind;
        with_lock (Alloc) {
            Y_DEFER { ReleaseRow(); };

            SetInputRow(cells);
            return SerializeResult(Graph->GetValue(), maxSerializedBytes);
        }
    }

    Ydb::Value EvaluateDefault(ui64 maxCellBytes) {
        TThrowingBindTerminator bind;
        with_lock (Alloc) {
            Y_DEFER { ReleaseRow(); };
            SetInputRow({});
            const auto value = Graph->GetValue();
            TStringProviderBackend data;
            Y_ENSURE(MakeResultCell(value, data).Size() <= maxCellBytes, "DEFAULT value exceeds the maximum cell size");
            Ydb::Value result;
            ExportValueToProto(ResultType, value, result);
            return result;
        }
    }

private:
    void PrepareInput(const TStructType* rowType) {
        Y_ENSURE(rowType->GetMembersCount() == Input.size(), "Generated column input schema has a different number of columns");
        THashSet<TString> names;

        for (const auto& column : Input) {
            Y_ENSURE(names.insert(column.Name).second, "Duplicate generated column input '" << column.Name << "'");

            const ui32 index = rowType->GetMemberIndex(column.Name);
            const auto* memberType = rowType->GetMemberType(index);
            auto* expected = MakeValueType(column.Type, Env);

            // PostgreSQL values represent NULL directly.
            if (!column.NotNull && !expected->IsPg()) {
                expected = TOptionalType::Create(expected, Env);
            }

            Y_ENSURE(memberType->IsSameType(*expected), "Invalid generated column input type for '" << column.Name << "'");
            InputPositions.push_back(index);
        }
    }

    void PrepareOutput(const TType* resultType) {
        Y_ENSURE(UnwrapOptional(resultType)->IsSameType(*MakeValueType(Output.Type, Env)),
            "Invalid generated column output type for '" << Output.Name << "'");

        if (Output.Type.GetTypeId() == NScheme::NTypeIds::Pg && !Output.TypeMod.empty()) {
            const auto typeMod = NPg::BinaryTypeModFromTextTypeMod(Output.TypeMod, Output.Type.GetPgTypeDesc());
            Y_ENSURE(!typeMod.Error, typeMod.Error.GetOrElse(""));
            OutputTypeMod = typeMod.Typmod;
        }
    }

    void PrepareGraph(const TRowProgramNodes& nodes) {
        auto factory = GetCompositeWithBuiltinFactory({GetYqlFactory(), NYql::GetPgFactory()});
        TComputationPatternOpts options(Alloc.Ref(), Env, std::move(factory), Registry.Get(),
            NUdf::EValidateMode::None, NUdf::EValidatePolicy::Exception, "OFF", EGraphPerProcess::Multi,
            nullptr, nullptr, nullptr, nullptr, nodes.LanguageVersion);

        TExploringNodeVisitor explorer;
        explorer.Walk(nodes.Result.GetNode(), Env);
        Pattern = MakeComputationPattern(explorer, nodes.Result, {nodes.Argument.GetNode()}, options);

        Graph = Pattern->Clone(options.ToComputationOptions(*Random, *Time));
        Graph->Prepare();
        RowEntry = Graph->GetEntryPoint(0, false);
    }

    void SetInputRow(TConstArrayRef<TCell> cells) {
        // Constant expressions may have no row entry point.
        if (!RowEntry) {
            return;
        }

        NUdf::TUnboxedValue* items = nullptr;
        // Own the row while cell conversion can throw.
        NUdf::TUnboxedValue row = Graph->GetHolderFactory().CreateDirectArrayHolder(Input.size(), items);

        for (size_t i = 0; i < Input.size(); ++i) {
            const auto& column = Input[i];
            Y_ENSURE(!column.NotNull || !cells[i].IsNull(), "Generated column input '" << column.Name << "' must be non-NULL");
            items[InputPositions[i]] = GetCellValue(cells[i], column.Type);
        }

        RowEntry->SetValue(Graph->GetContext(), std::move(row));
    }

    TCell MakeResultCell(const NUdf::TUnboxedValue& value, TStringProviderBackend& data) const {
        Y_ENSURE(!Output.NotNull || value, "Generated column '" << Output.Name << "' must be non-NULL");

        TMaybe<TString> error;
        const auto cell = MakeCell(Output.Type, value, data, false, OutputTypeMod, &error);
        Y_ENSURE(!error, "Failed to convert generated column '" << Output.Name << "': " << error.GetOrElse(""));
        return cell;
    }

    TRowProgramValue SerializeResult(const NUdf::TUnboxedValue& value, ui64 maxSerializedBytes) const {
        TStringProviderBackend data;
        const auto cell = MakeResultCell(value, data);
        const TConstArrayRef<TCell> cells{&cell, 1};
        Y_ENSURE(TSerializedCellVec::SerializedSize(cells) <= maxSerializedBytes,
            "Generated column result exceeds the backfill result limit");
        return {TSerializedCellVec::Serialize(cells), cell.Size()};
    }

    void ReleaseRow() {
        if (RowEntry) {
            RowEntry->SetValue(Graph->GetContext(), {});
        }

        // Cached intermediates can retain values from the previous row.
        Graph->InvalidateCaches();
    }

    // The graph borrows the function registry.
    const TIntrusiveConstPtr<IFunctionRegistry> Registry;
    TScopedAlloc Alloc;
    TTypeEnvironment Env;
    const TIntrusivePtr<IRandomProvider> Random;
    const TIntrusivePtr<ITimeProvider> Time;

    TVector<TRowColumn> Input;
    TRowColumn Output;
    TVector<ui32> InputPositions;
    i32 OutputTypeMod = -1;

    IComputationPattern::TPtr Pattern;
    TAutoPtr<IComputationGraph> Graph;
    IComputationExternalNode* RowEntry = nullptr;
    TType* ResultType = nullptr;
};

}

TString SerializeRowProgram(TRuntimeNode row, TRuntimeNode result, const TTypeEnvironment& env, ui32 langVersion) {
    auto* versionType = TDataType::Create(NUdf::TDataType<ui32>::Id, env);
    auto* version = TDataLiteral::Create(NUdf::TUnboxedValuePod(langVersion), versionType, env);

    const TRuntimeNode items[] = {row, result, TRuntimeNode(version, true)};
    TType* types[] = {row.GetStaticType(), result.GetStaticType(), versionType};
    auto* tupleType = TTupleType::Create(3, types, env);
    auto* tuple = TTupleLiteral::Create(3, items, tupleType, env);

    return SerializeRuntimeNode(TRuntimeNode(tuple, true), env.GetNodeStack());
}

TRowProgramResult PrepareRowProgram(TStringBuf program, TConstArrayRef<TRowColumn> input, const TRowColumn& output,
    const IFunctionRegistry& registry, ui64 memoryLimit, const TAlignedPagePoolCounters* counters)
{
    TRowProgramResult result;
    try {
        Y_ENSURE(memoryLimit != 0, "Generated column memory limit must be positive");
        result.Program = std::make_unique<TRowProgram>(program, input, output, registry, memoryLimit, counters,
            CreateDefaultRandomProvider(), CreateDefaultTimeProvider());
    } catch (const TMemoryLimitExceededException&) {
        result.Issues.AddIssue(NYql::TIssue("Generated column program preparation exceeded its memory limit"));
    } catch (...) {
        result.Issues.AddIssue(NYql::TIssue(TStringBuilder() << "Failed to prepare generated column program: " << CurrentExceptionMessage()));
    }

    return result;
}

Ydb::Value EvaluateDefaultProgram(TStringBuf program, const TRowColumn& output,
    const NMiniKQL::IFunctionRegistry& registry, IRandomProvider& random, ITimeProvider& time,
    ui64 memoryLimit, ui64 maxCellBytes)
{
    Y_ENSURE(memoryLimit != 0, "DEFAULT program memory limit must be positive");
    TRowProgram compiled(program, {}, output, registry, memoryLimit, nullptr, &random, &time);
    return compiled.EvaluateDefault(maxCellBytes);
}

}
