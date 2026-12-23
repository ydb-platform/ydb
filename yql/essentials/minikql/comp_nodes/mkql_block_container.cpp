#include "mkql_block_container.h"

#include <yql/essentials/minikql/computation/mkql_block_impl.h>

#include <yql/essentials/minikql/arrow/arrow_defs.h>
#include <yql/essentials/minikql/arrow/arrow_util.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_node_builder.h>
#include <yql/essentials/public/udf/arrow/args_dechunker.h>

#include <algorithm>

namespace NKikimr {
namespace NMiniKQL {

namespace {

class TBlockAsContainerExec {
public:
    TBlockAsContainerExec(const TVector<TType*>& argTypes, const std::shared_ptr<arrow::DataType>& returnArrowType)
        : ArgTypes(argTypes)
        , ReturnArrowType(returnArrowType)
    {
    }

    arrow::Status Exec(arrow::compute::KernelContext* ctx, const arrow::compute::ExecBatch& batch, arrow::Datum* res) const {
        const size_t scalarCount = std::count_if(batch.values.begin(), batch.values.end(), [](const auto& value) {
            return value.is_scalar();
        });
        if (scalarCount == batch.values.size()) {
            // return scalar too
            std::vector<std::shared_ptr<arrow::Scalar>> arrowValue;
            for (const auto& x : batch.values) {
                arrowValue.emplace_back(x.scalar());
            }

            *res = arrow::Datum(std::make_shared<arrow::StructScalar>(arrowValue, ReturnArrowType));
            return arrow::Status::OK();
        }

<<<<<<< HEAD
        auto newArrayData = arrow::ArrayData::Make(ReturnArrowType, length, {nullptr}, 0, 0);
        MKQL_ENSURE(ArgTypes.size() == batch.values.size(), "Mismatch batch columns");
        for (ui32 i = 0; i < batch.values.size(); ++i) {
            const auto& datum = batch.values[i];
            if (datum.is_scalar()) {
                // expand scalar to array
                auto expandedArray = MakeArrayFromScalar(*datum.scalar(), length, AS_TYPE(TBlockType, ArgTypes[i])->GetItemType(), *ctx->memory_pool());
                newArrayData->child_data.push_back(expandedArray.array());
            } else {
                newArrayData->child_data.push_back(datum.array());
=======
        MKQL_ENSURE(ArgTypes_.size() == batch.values.size(), "Mismatch batch columns");
        if (!scalarCount) {
            *res = MakeContainer(batch.values, batch.length);
            return arrow::Status::OK();
        }

        auto columns = batch.values;
        for (size_t i = 0; i < columns.size(); ++i) {
            if (columns[i].is_scalar()) {
                auto* itemType = AS_TYPE(TBlockType, ArgTypes_[i])->GetItemType();
                columns[i] = MakeArrayFromScalar(*columns[i].scalar(), batch.length, itemType, *ctx->memory_pool());
>>>>>>> 25a5ca36dcc (Fix MiniKQL tuple and struct construction when scalar expansion produces multiple chunks)
            }
        }

        // Expanded strings can split at different rows. Align all fields before building each struct.
        NYql::NUdf::TArgsDechunker dechunker(std::move(columns));
        std::vector<arrow::Datum> chunk;
        TVector<std::shared_ptr<arrow::ArrayData>> containers;
        ui64 chunkLen;
        while (dechunker.Next(chunk, chunkLen)) {
            containers.push_back(MakeContainer(chunk, chunkLen));
        }
        *res = MakeArray(containers);
        return arrow::Status::OK();
    }

private:
<<<<<<< HEAD
    const TVector<TType*> ArgTypes;
    const std::shared_ptr<arrow::DataType> ReturnArrowType;
=======
    std::shared_ptr<arrow::ArrayData> MakeContainer(const std::vector<arrow::Datum>& columns, size_t length) const {
        auto data = arrow::ArrayData::Make(ReturnArrowType_, length, {nullptr}, 0, 0);
        data->child_data.reserve(columns.size());
        for (const auto& column : columns) {
            data->child_data.push_back(column.array());
        }
        return data;
    }

    const TVector<TType*> ArgTypes_;
    const std::shared_ptr<arrow::DataType> ReturnArrowType_;
>>>>>>> 25a5ca36dcc (Fix MiniKQL tuple and struct construction when scalar expansion produces multiple chunks)
};

std::shared_ptr<arrow::compute::ScalarKernel> MakeBlockAsContainerKernel(const TVector<TType*>& argTypes, TType* resultType) {
    std::shared_ptr<arrow::DataType> returnArrowType;
    MKQL_ENSURE(ConvertArrowType(AS_TYPE(TBlockType, resultType)->GetItemType(), returnArrowType), "Unsupported arrow type");
    auto exec = std::make_shared<TBlockAsContainerExec>(argTypes, returnArrowType);
    auto kernel = std::make_shared<arrow::compute::ScalarKernel>(ConvertToInputTypes(argTypes), ConvertToOutputType(resultType),
                                                                 [exec](arrow::compute::KernelContext* ctx, const arrow::compute::ExecBatch& batch, arrow::Datum* res) {
                                                                     return exec->Exec(ctx, batch, res);
                                                                 });

    kernel->null_handling = arrow::compute::NullHandling::COMPUTED_NO_PREALLOCATE;
    return kernel;
}

} // namespace

IComputationNode* WrapBlockAsContainer(TCallable& callable, const TComputationNodeFactoryContext& ctx) {
    TComputationNodePtrVector argsNodes;
    TVector<TType*> argsTypes;
    for (ui32 i = 0; i < callable.GetInputsCount(); ++i) {
        argsNodes.push_back(LocateNode(ctx.NodeLocator, callable, i));
        argsTypes.push_back(callable.GetInput(i).GetStaticType());
    }

    auto kernel = MakeBlockAsContainerKernel(argsTypes, callable.GetType()->GetReturnType());
    return new TBlockFuncNode(ctx.Mutables, ctx.RuntimeSettings->DatumValidation.Get(), callable.GetType()->GetName(), std::move(argsNodes), argsTypes, callable.GetType()->GetReturnType(), *kernel, kernel);
}

} // namespace NMiniKQL
} // namespace NKikimr
