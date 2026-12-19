#include "mkql_block_container.h"

#include <yql/essentials/minikql/computation/mkql_block_impl.h>

#include <yql/essentials/minikql/arrow/arrow_defs.h>
#include <yql/essentials/minikql/arrow/arrow_util.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_node_builder.h>
#include <yql/essentials/public/udf/arrow/args_dechunker.h>

#include <algorithm>

namespace NKikimr::NMiniKQL {

namespace {

class TBlockAsContainerExec {
public:
    TBlockAsContainerExec(const TVector<TType*>& argTypes, const std::shared_ptr<arrow::DataType>& returnArrowType)
        : ArgTypes_(argTypes)
        , ReturnArrowType_(returnArrowType)
    {
    }

    arrow::Status Exec(arrow::compute::KernelContext* ctx, const arrow::compute::ExecBatch& batch, arrow::Datum* res) const {
        const size_t scalarCount = std::count_if(batch.values.begin(), batch.values.end(), [](const auto& value) {
            return value.is_scalar();
        });
        if (scalarCount == batch.values.size()) {
            // return scalar too
            std::vector<std::shared_ptr<arrow::Scalar>> arrowValue;
            arrowValue.reserve(batch.values.size());
            for (const auto& x : batch.values) {
                arrowValue.emplace_back(x.scalar());
            }

            *res = arrow::Datum(std::make_shared<arrow::StructScalar>(arrowValue, ReturnArrowType_));
            return arrow::Status::OK();
        }

        MKQL_ENSURE(ArgTypes_.size() == batch.values.size(), "Mismatch batch columns");
        if (!scalarCount) {
            *res = MakeContainer(batch.values, batch.length);
            return arrow::Status::OK();
        }

        auto columns = batch.values;
        bool chunked = false;
        for (size_t i = 0; i < columns.size(); ++i) {
            if (columns[i].is_scalar()) {
                auto* itemType = AS_TYPE(TBlockType, ArgTypes_[i])->GetItemType();
                columns[i] = MakeArrayFromScalar(*columns[i].scalar(), batch.length, itemType, *ctx->memory_pool());
                chunked |= columns[i].kind() == arrow::Datum::CHUNKED_ARRAY;
            }
        }
        if (!chunked) {
            *res = MakeContainer(columns, batch.length);
            return arrow::Status::OK();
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

} // namespace NKikimr::NMiniKQL
