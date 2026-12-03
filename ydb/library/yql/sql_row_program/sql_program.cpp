#include "sql_program.h"

#include <ydb/core/engine/minikql/minikql_engine_host.h>
#include <ydb/core/engine/mkql_keys.h>

#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/parser/pg_catalog/catalog.h>
#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>
#include <yql/essentials/public/purecalc/common/interface.h>

#include <util/generic/hash_set.h>
#include <util/string/builder.h>

namespace NKikimr::NSqlRowProgram {
namespace {

class TInputSpec : public NYql::NPureCalc::TInputSpecBase {
public:
    explicit TInputSpec(NYT::TNode schema)
        : Schemas{std::move(schema)}
    {}

    const TVector<NYT::TNode>& GetSchemas() const override {
        return Schemas;
    }

private:
    TVector<NYT::TNode> Schemas;
};

class TOutputSpec : public NYql::NPureCalc::TOutputSpecBase {
public:
    explicit TOutputSpec(NYT::TNode schema)
        : Schema(std::move(schema))
    {}

    const NYT::TNode& GetSchema() const override {
        return Schema;
    }

private:
    NYT::TNode Schema;
};

}
}

template <>
struct NYql::NPureCalc::TInputSpecTraits<NKikimr::NSqlRowProgram::TInputSpec> {
    static constexpr bool IsPartial = false;
    static constexpr bool SupportPushStreamMode = true;
    using TConsumerType = NYql::NPureCalc::TWorkerHolder<NYql::NPureCalc::IPushStreamWorker>;

    static TConsumerType MakeConsumer(const NKikimr::NSqlRowProgram::TInputSpec&, TConsumerType worker) {
        return worker;
    }
};

template <>
struct NYql::NPureCalc::TOutputSpecTraits<NKikimr::NSqlRowProgram::TOutputSpec> {
    static constexpr bool IsPartial = false;
    static constexpr bool SupportPushStreamMode = true;

    static void SetConsumerToWorker(const NKikimr::NSqlRowProgram::TOutputSpec&,
        NYql::NPureCalc::IPushStreamWorker* worker,
        THolder<NYql::NPureCalc::IConsumer<const NYql::NUdf::TUnboxedValue*>> consumer)
    {
        worker->SetConsumer(std::move(consumer));
    }
};

namespace NKikimr::NSqlRowProgram {
namespace {

using namespace NMiniKQL;
using namespace NYql::NPureCalc;

NYT::TNode MakeSchema(TConstArrayRef<TSqlColumn> columns) {
    auto members = NYT::TNode::CreateList();
    THashSet<TString> names;
    for (const auto& column : columns) {
        Y_ENSURE(names.insert(column.Name).second, "Duplicate SQL schema column: " << column.Name);
        auto type = NYT::TNode::CreateList();
        if (column.Type.GetTypeId() == NScheme::NTypeIds::Pg) {
            type.Add("PgType").Add(NYql::NPg::LookupType(NPg::PgTypeIdFromTypeDesc(column.Type.GetPgTypeDesc())).Name);
        } else {
            type.Add("DataType");
            if (column.Type.GetTypeId() == NScheme::NTypeIds::Decimal) {
                const auto decimal = column.Type.GetDecimalType();
                type.Add("Decimal").Add(ToString(decimal.GetPrecision())).Add(ToString(decimal.GetScale()));
            } else {
                type.Add(NScheme::TypeName(column.Type));
            }
            if (!column.NotNull) {
                type = NYT::TNode::CreateList().Add("OptionalType").Add(std::move(type));
            }
        }
        members.Add(NYT::TNode::CreateList().Add(column.Name).Add(std::move(type)));
    }
    return NYT::TNode::CreateList().Add("StructType").Add(std::move(members));
}

class TSqlProgram final : public ISqlProgram {
    struct TOutputColumn {
        TSqlColumn Schema;
        ui32 Position = 0;
        i32 TypeMod = -1;
    };

    class TOutputConsumer final : public IConsumer<const NYql::NUdf::TUnboxedValue*> {
    public:
        explicit TOutputConsumer(TSqlProgram& owner)
            : Owner(owner)
        {
            Cells.reserve(Owner.OutputColumns.size());
        }

        void OnObject(const NYql::NUdf::TUnboxedValue* row) override {
            Y_ENSURE(Owner.Ready, "SQL program must produce output only when an input row is supplied");
            Y_ENSURE(++Owner.OutputRows == 1, "SQL row expression must produce exactly one row");
            TStringProviderBackend data;
            Cells.clear();
            for (const auto& column : Owner.OutputColumns) {
                const auto value = row->GetElement(column.Position);
                Y_ENSURE(!column.Schema.NotNull || value,
                    "Generated column '" << column.Schema.Name << "' must be non-NULL");
                TMaybe<TString> error;
                Cells.push_back(MakeCell(column.Schema.Type, value, data, false, column.TypeMod, &error));
                Y_ENSURE(!error, "Failed to convert generated column '" << column.Schema.Name << "': " << error.GetOrElse(""));
            }
            Owner.Result = TSerializedCellVec::Serialize(Cells);
        }

        void OnFinish() override {}

    private:
        TSqlProgram& Owner;
        TVector<TCell> Cells;
    };

public:
    TSqlProgram(TString sql, TConstArrayRef<TSqlColumn> inputSchema, TConstArrayRef<TSqlColumn> outputSchema,
        bool ansiInForEmptyOrNullableItemsCollections)
        : InputColumns(inputSchema.begin(), inputSchema.end())
    {
        Y_ENSURE(!outputSchema.empty(), "SQL row expression requires an output schema");
        for (const auto& column : outputSchema) {
            auto& output = OutputColumns.emplace_back();
            output.Schema = column;
            if (column.Type.GetTypeId() == NScheme::NTypeIds::Pg && !column.TypeMod.empty()) {
                const auto typeMod = NPg::BinaryTypeModFromTextTypeMod(column.TypeMod, column.Type.GetPgTypeDesc());
                Y_ENSURE(!typeMod.Error, typeMod.Error.GetOrElse(""));
                output.TypeMod = typeMod.Typmod;
            }
        }

        // KQP's SQL compiler requires a gateway, database and request context;
        // its literal executor consumes physical transactions and a task graph.
        // This scan only needs a typed row expression, so use the existing SQL
        // and MiniKQL compiler library directly, without query-service actors.
        // TODO: Backlog: align the language version with KQP.
        TProgramFactoryOptions options;
        options.SetLLVMSettings("OFF");
        auto factory = MakeProgramFactory(options);
        TStringBuilder query;
        query << "PRAGMA JsonQueryReturnsJsonDocument;\nPRAGMA AnsiLike;\n";
        if (ansiInForEmptyOrNullableItemsCollections) {
            query << "PRAGMA AnsiInForEmptyOrNullableItemsCollections;\n";
        }
        sql = query << sql;
        Program = factory->MakePushStreamProgram(TInputSpec(MakeSchema(inputSchema)),
            TOutputSpec(MakeSchema(outputSchema)), std::move(sql), ETranslationMode::SQL);
        Worker = Program->Apply(MakeHolder<TOutputConsumer>(*this));

        const auto* inputType = Worker->GetInputType();
        for (const auto& column : InputColumns) {
            InputPositions.push_back(inputType->GetMemberIndex(column.Name));
        }
        const auto* outputType = static_cast<const TStructType*>(Worker->GetOutputType());
        for (auto& column : OutputColumns) {
            column.Position = outputType->GetMemberIndex(column.Schema.Name);
        }
        Ready = true;
    }

    TString Evaluate(TConstArrayRef<TCell> inputCells) override {
        Y_ENSURE(inputCells.size() == InputColumns.size(), "SQL input row does not match its schema");
        TThrowingBindTerminator bind;
        with_lock(Worker->GetScopedAlloc()) {
            OutputRows = 0;
            Result.clear();
            NYql::NUdf::TUnboxedValue* items = nullptr;
            NYql::NUdf::TUnboxedValue input =
                Worker->GetGraph().GetHolderFactory().CreateDirectArrayHolder(InputColumns.size(), items);
            for (size_t i = 0; i < InputColumns.size(); ++i) {
                Y_ENSURE(!InputColumns[i].NotNull || !inputCells[i].IsNull(),
                    "SQL input column '" << InputColumns[i].Name << "' must be non-NULL");
                items[InputPositions[i]] = GetCellValue(inputCells[i], InputColumns[i].Type);
            }
            Worker->Push(std::move(input));
            Y_ENSURE(OutputRows == 1, "SQL row expression must produce exactly one row");
        }
        return std::move(Result);
    }

private:
    TVector<TSqlColumn> InputColumns;
    TVector<ui32> InputPositions;
    TVector<TOutputColumn> OutputColumns;
    TString Result;
    size_t OutputRows = 0;
    bool Ready = false;
    THolder<TPushStreamProgram<TInputSpec, TOutputSpec>> Program;
    TWorkerHolder<IPushStreamWorker> Worker;
};

}

TSqlProgramCompileResult CompileSqlProgram(TString sql,
    TConstArrayRef<TSqlColumn> inputSchema, TConstArrayRef<TSqlColumn> outputSchema,
    bool ansiInForEmptyOrNullableItemsCollections)
{
    TSqlProgramCompileResult result;
    try {
        result.Program = MakeHolder<TSqlProgram>(std::move(sql), inputSchema, outputSchema,
            ansiInForEmptyOrNullableItemsCollections);
    } catch (const TCompileError& error) {
        result.Issues.AddIssue(NYql::TIssue(TStringBuilder()
            << "Failed to compile SQL row expression: " << error.what() << ": " << error.GetIssues()));
    } catch (...) {
        result.Issues.AddIssue(NYql::TIssue(TStringBuilder()
            << "Failed to compile SQL row expression: " << CurrentExceptionMessage()));
    }
    return result;
}

}
