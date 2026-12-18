#include "custom_registry.h"
#include "execution.h"
#include "stream_logic.h"

#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sparsed/accessor.h>

#include <ydb/library/conclusion/verify/verify.h>
#include <ydb/library/formats/arrow/arrow_helpers.h>
#include <ydb/library/formats/arrow/validation/validation.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/compute/api.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/compute/kernel.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/table.h>
#include <yql/essentials/core/arrow_kernels/registry/registry.h>
#include <yql/essentials/core/arrow_kernels/request/request.h>
#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>
#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace NKikimr::NArrow::NSSA {

TConclusion<TExecutionResult> TStreamLogicProcessor::DoExecute(
    const TProcessorContext& context, const TExecutionNodeContext& /*nodeContext*/) const {
<<<<<<< HEAD:ydb/core/formats/arrow/program/stream_logic.cpp
    AFL_VERIFY(context.GetResources().GetAccessorOptional(GetOutputColumnIdOnce()));
=======
    YDB_LOG_VERIFY_OR_FAIL(context.GetResources().GetAccessorOptional(GetOutputColumnIdOnce()),
        {"event", "short_circuit_result_not_found"},
        {"column_id", GetOutputColumnIdOnce()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493)):ydb/core/formats/arrow/program/short_circuit_logic.cpp
    return TExecutionResult::Done();
}

TConclusion<bool> TStreamLogicProcessor::AddMonoValue(
    const bool monoValue, const std::shared_ptr<IChunkedArray>& accResult, const TProcessorContext& context) const {
    if (Operation == NKernels::EOperation::And) {
        if (monoValue) {
            if (!accResult) {
                context.MutableResources().AddVerified(GetOutputColumnIdOnce(),
                    NAccessor::TSparsedArray::BuildTrueArrayUI8(context.GetResources().GetRecordsCountRobustVerified()), false);
            }
            return false;
        } else {
            context.MutableResources().Upsert(GetOutputColumnIdOnce(),
                NAccessor::TSparsedArray::BuildFalseArrayUI8(context.GetResources().GetRecordsCountRobustVerified()), false);
            return true;
        }
    } else if (Operation == NKernels::EOperation::Or) {
        if (!monoValue) {
            if (!accResult) {
                context.MutableResources().AddVerified(GetOutputColumnIdOnce(),
                    NAccessor::TSparsedArray::BuildFalseArrayUI8(context.GetResources().GetRecordsCountRobustVerified()), false);
            }
            return false;
        } else {
            context.MutableResources().Upsert(GetOutputColumnIdOnce(),
                NAccessor::TSparsedArray::BuildTrueArrayUI8(context.GetResources().GetRecordsCountRobustVerified()), false);
            return true;
        }
    }
    Y_FAIL();
    return false;
}

TConclusion<bool> TStreamLogicProcessor::CombineInput(const ui32 inputId, const TProcessorContext& context) const {
    auto result = Function->Call(TColumnChainInfo::BuildVector({ GetOutputColumnIdOnce(), inputId }), context.GetResources());
    if (result.IsFail()) {
        return result;
    }
    auto datum = result.DetachResult();
    context.MutableResources().Remove(GetOutputColumnIdOnce());
    context.MutableResources().AddCalculated(GetOutputColumnIdOnce(), datum);
    return IsFinishDatum(datum);
}

TConclusion<bool> TStreamLogicProcessor::OnInputReady(
    const ui32 inputId, const TProcessorContext& context, const TExecutionNodeContext& /*nodeContext*/) const {
<<<<<<< HEAD:ydb/core/formats/arrow/program/stream_logic.cpp
    AFL_VERIFY(!context.GetResources().HasMarker(FinishMarker));
    const auto& accResult = context.GetResources().GetAccessorOptional(GetOutputColumnIdOnce());
=======
    YDB_LOG_VERIFY_OR_FAIL(!context.GetResources().HasMarker(FinishMarker),
        {"event", "short_circuit_input_after_finish"},
        {"column_id", GetOutputColumnIdOnce()},
        {"input_id", inputId});
    const auto& accumulatedResult = context.GetResources().GetAccessorOptional(GetOutputColumnIdOnce());
    std::optional<bool> monoResult;
    if (accumulatedResult) {
        auto isMonoResult = GetMonoInput(accumulatedResult);
        if (isMonoResult.IsFail()) {
            return isMonoResult;
        }
        monoResult = isMonoResult.DetachResult();
    }
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493)):ydb/core/formats/arrow/program/short_circuit_logic.cpp

    if (auto accInput = context.GetResources().GetAccessorOptional(inputId)) {
        TConclusion<std::optional<bool>> isMonoInput = GetMonoInput(accInput);
        if (isMonoInput.IsFail()) {
            return isMonoInput;
        }
        if (isMonoInput.GetResult()) {
            return AddMonoValue(*isMonoInput.GetResult(), accResult, context);
        }
<<<<<<< HEAD:ydb/core/formats/arrow/program/stream_logic.cpp
        if (!accResult) {
            AFL_VERIFY(accInput->GetDataType()->id() == arrow::uint8()->id())("type", accInput->GetDataType()->ToString());
            context.MutableResources().AddVerified(GetOutputColumnIdOnce(), accInput, false);
=======
        if (!accumulatedResult) {
            YDB_LOG_VERIFY_OR_FAIL(accessorInput->GetDataType()->id() == arrow::uint8()->id(),
                {"event", "short_circuit_input_type_unexpected"},
                {"input_id", inputId},
                {"type", accessorInput->GetDataType()->ToString()});
            context.MutableResources().AddVerified(GetOutputColumnIdOnce(), accessorInput, false);
        } else if (monoResult) {
            YDB_LOG_VERIFY_OR_FAIL(accessorInput->GetDataType()->id() == arrow::uint8()->id(),
                {"event", "short_circuit_input_type_unexpected"},
                {"input_id", inputId},
                {"type", accessorInput->GetDataType()->ToString()});
            context.MutableResources().Upsert(GetOutputColumnIdOnce(), accessorInput, false);
            return IsFinishAccessor(accessorInput);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493)):ydb/core/formats/arrow/program/short_circuit_logic.cpp
        } else {
            return CombineInput(inputId, context);
        }
        return false;
    } else {
        const auto& scalarInput = context.GetResources().GetConstantScalarOptional(inputId);
        YDB_LOG_VERIFY_OR_FAIL(!!scalarInput,
            {"event", "short_circuit_input_not_found"},
            {"input_id", inputId});
        if (!scalarInput->is_valid) {
<<<<<<< HEAD:ydb/core/formats/arrow/program/stream_logic.cpp
            AFL_VERIFY(scalarInput->type->id() == arrow::uint8()->id())("type", scalarInput->type->ToString());
            if (!accResult) {
                context.MutableResources().AddVerified(GetOutputColumnIdOnce(),
                    std::make_shared<NAccessor::TTrivialArray>(TStatusValidator::GetValid(arrow::MakeArrayFromScalar(
                        *scalarInput, context.GetResources().GetRecordsCountRobustVerified()))), false);
=======
            YDB_LOG_VERIFY_OR_FAIL(scalarInput->type->id() == arrow::uint8()->id(),
                {"event", "short_circuit_input_type_unexpected"},
                {"input_id", inputId},
                {"type", scalarInput->type->ToString()});
            if (!accumulatedResult) {
                auto nullArray = arrow::MakeArrayFromScalar(*scalarInput, context.GetResources().GetRecordsCountRobustVerified());
                YDB_LOG_VERIFY_OR_FAIL(nullArray.ok(),
                    {"event", "short_circuit_null_array_build_failed"},
                    {"input_id", inputId},
                    {"status", nullArray.status().ToString()});
                context.MutableResources().AddVerified(
                    GetOutputColumnIdOnce(), std::make_shared<NAccessor::TTrivialArray>(*nullArray), false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493)):ydb/core/formats/arrow/program/short_circuit_logic.cpp
                return false;
            }
            return CombineInput(inputId, context);
        }

        TConclusion<bool> isMonoInput = GetMonoInput(scalarInput);
        if (isMonoInput.IsFail()) {
            return isMonoInput;
        }

        return AddMonoValue(isMonoInput.GetResult(), accResult, context);
    }
}

ui64 TStreamLogicProcessor::DoGetWeight() const {
    return 1;
}

class TSpecFunctionsOperator {
private:
    TIntrusivePtr<NMiniKQL::IFunctionRegistry> Registry;
    NMiniKQL::TComputationNodeFactory Factory;
    std::vector<std::shared_ptr<const arrow::compute::ScalarKernel>> Kernels;
    std::vector<std::shared_ptr<const arrow::compute::ScalarFunction>> Functions;

public:
    const std::shared_ptr<const arrow::compute::ScalarFunction>& GetANDKernel() const {
        return Functions[0];
    }

    const std::shared_ptr<const arrow::compute::ScalarFunction>& GetORKernel() const {
        return Functions[1];
    }

    TSpecFunctionsOperator() {
        auto mutableRegistry = NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry())->Clone();
        NMiniKQL::FillStaticModules(*mutableRegistry);
        Registry = mutableRegistry;
        Factory = NMiniKQL::GetBuiltinFactory();
        NYql::TKernelRequestBuilder b(*Registry);

        NYql::TExprContext ctx;

        auto boolType = ctx.template MakeType<NYql::TDataExprType>(NYql::EDataSlot::Bool);
        auto blockBoolType = ctx.template MakeType<NYql::TBlockExprType>(boolType);
        auto scalarBoolType = ctx.template MakeType<NYql::TScalarExprType>(boolType);
        constexpr size_t kernelsPerOperation = 4;
        const auto operations = {NYql::TKernelRequestBuilder::EBinaryOp::And, NYql::TKernelRequestBuilder::EBinaryOp::Or};
        for (const auto op : operations) {
            b.AddBinaryOp(op, blockBoolType, blockBoolType, blockBoolType);
            b.AddBinaryOp(op, blockBoolType, scalarBoolType, blockBoolType);
            b.AddBinaryOp(op, scalarBoolType, blockBoolType, blockBoolType);
            b.AddBinaryOp(op, scalarBoolType, scalarBoolType, scalarBoolType);
        }
        auto s = b.Serialize();
        Kernels = NYql::LoadKernels(s, *Registry, Factory);
<<<<<<< HEAD:ydb/core/formats/arrow/program/stream_logic.cpp
        AFL_VERIFY(Kernels.size() == operations.size() * kernelsPerOperation);
=======
        YDB_LOG_VERIFY_OR_THROW(Kernels.size() == operations.size() * kernelsPerOperation);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493)):ydb/core/formats/arrow/program/short_circuit_logic.cpp

        for (size_t operationIndex = 0; operationIndex < operations.size(); ++operationIndex) {
            const auto& firstKernel = Kernels[operationIndex * kernelsPerOperation];
            arrow::compute::Arity arity(firstKernel->signature->in_types().size(), firstKernel->signature->is_varargs());
            auto func = std::make_shared<arrow::compute::ScalarFunction>("local_function", arity, nullptr);
            for (size_t shapeIndex = 0; shapeIndex < kernelsPerOperation; ++shapeIndex) {
                TStatusValidator::ValidateOrThrow(func->AddKernel(*Kernels[operationIndex * kernelsPerOperation + shapeIndex]));
            }
            Functions.push_back(func);
        }
    }
};

TStreamLogicProcessor::TStreamLogicProcessor(
    std::vector<TColumnChainInfo>&& input, const TColumnChainInfo& output, const NKernels::EOperation op)
    : TBase(std::move(input), { output }, EProcessorType::StreamLogic)
    , Operation(op) {
    if (Operation == NKernels::EOperation::And) {
        Function = std::make_shared<TKernelFunction>(Singleton<TSpecFunctionsOperator>()->GetANDKernel());
    } else if (Operation == NKernels::EOperation::Or) {
        Function = std::make_shared<TKernelFunction>(Singleton<TSpecFunctionsOperator>()->GetORKernel());
    } else {
<<<<<<< HEAD:ydb/core/formats/arrow/program/stream_logic.cpp
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493)):ydb/core/formats/arrow/program/short_circuit_logic.cpp
    }
}

NJson::TJsonValue TStreamLogicProcessor::DoDebugJson() const {
    NJson::TJsonValue result = NJson::JSON_MAP;
    result.InsertValue("op", ::ToString(Operation));
    return result;
}

bool TStreamLogicProcessor::IsFinishDatum(const arrow::Datum& datum) const {
    const auto arrChecker = [&](const arrow::Array& arr) {
<<<<<<< HEAD:ydb/core/formats/arrow/program/stream_logic.cpp
        AFL_VERIFY(arr.type()->id() == arrow::uint8()->id());
=======
        YDB_LOG_VERIFY_OR_THROW(arr.type()->id() == arrow::uint8()->id());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493)):ydb/core/formats/arrow/program/short_circuit_logic.cpp
        const arrow::UInt8Array& ui8Arr = static_cast<const arrow::UInt8Array&>(arr);
        const ui8* values = ui8Arr.raw_values();
        if (Operation == NKernels::EOperation::And) {
            for (ui32 i = 0; i < ui8Arr.length(); ++i) {
                if (ui8Arr.IsNull(i) || values[i] != 0) {
                    return false;
                }
            }
        } else if (Operation == NKernels::EOperation::Or) {
            for (ui32 i = 0; i < ui8Arr.length(); ++i) {
                if (ui8Arr.IsNull(i) || values[i] == 0) {
                    return false;
                }
            }
        } else {
<<<<<<< HEAD:ydb/core/formats/arrow/program/stream_logic.cpp
            AFL_VERIFY(false)("op", Operation);
=======
            YDB_LOG_VERIFY_OR_THROW(false,
                {"op", Operation});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493)):ydb/core/formats/arrow/program/short_circuit_logic.cpp
        }
        return true;
    };
    if (datum.is_array()) {
        auto arr = datum.make_array();
        return arrChecker(*arr);
    } else if (datum.is_arraylike()) {
        auto arr = datum.chunked_array();
        AFL_VERIFY(arr->type()->id() == arrow::uint8()->id());
        for (auto&& chunk : arr->chunks()) {
            if (!arrChecker(*chunk)) {
                return false;
            }
        }
        return true;
    } else {
        AFL_VERIFY(false)("kind", (ui32)datum.kind());
        return false;
    }
}

TConclusion<std::optional<bool>> TStreamLogicProcessor::GetMonoInput(const std::shared_ptr<IChunkedArray>& inputArray) const {
    std::shared_ptr<arrow::Scalar> monoValue;
    const auto isMonoValue = inputArray->CheckOneValueAccessor(monoValue);
    if (!isMonoValue || !*isMonoValue || !monoValue->is_valid) {
        return std::optional<bool>();
    }
    const auto isFalseConclusion = ScalarIsFalse(monoValue);
    if (isFalseConclusion.IsFail()) {
        return isFalseConclusion;
    }
    return !*isFalseConclusion;
}

TConclusion<bool> TStreamLogicProcessor::GetMonoInput(const std::shared_ptr<arrow::Scalar>& scalar) const {
    AFL_VERIFY(scalar);
    AFL_VERIFY(scalar->type->id() == arrow::uint8()->id())("type", scalar->type->ToString());
    return static_cast<const arrow::UInt8Scalar*>(scalar.get())->value != 0;
}

}   // namespace NKikimr::NArrow::NSSA
