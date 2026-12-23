#include "dq_function_provider_impl.h"

#include <ydb/library/yql/dq/expr_nodes/dq_expr_nodes.h>
#include <ydb/library/yql/providers/function/expr_nodes/dq_function_expr_nodes.h>

namespace NYql::NDqFunction {
namespace {

using namespace NNodes;

class TDqFunctionTypeAnnotationTransformer: public TVisitorTransformerBase {
public:
    TDqFunctionTypeAnnotationTransformer(TDqFunctionState::TPtr state)
        : TVisitorTransformerBase(true)
        , State(state)
    {

        using TSelf = TDqFunctionTypeAnnotationTransformer;
        AddHandler({TDqSqlExternalFunction::CallableName()}, Hndl(&TSelf::HandleExternalFunction));
        AddHandler({TFunctionTransformSettings::CallableName()}, Hndl(&TSelf::HandleSettings));
    }

    TStatus HandleExternalFunction(TExprBase input, TExprContext& ctx) {
        const auto function = input.Cast<TDqSqlExternalFunction>();
        TDqFunctionDescription key;
        key.Type = function.TransformType().Ref().Tail().Content();
        key.FunctionName = function.TransformName().Ref().Tail().Content();
        const TStructExprType* inputType = nullptr;
        const TStructExprType* outputType = nullptr;
        for (const auto& tuple : function.Settings().Ref().Children()) {
            const auto name = tuple->Head().Content();
            if (name == "connection") {
                key.Connection = tuple->Tail().Tail().Content();
            } else if (name == "input_type" || name == "output_type") {
                const auto* type = tuple->Tail().GetTypeAnn()->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
                if (name == "input_type") {
                    inputType = type;
                } else {
                    outputType = type;
                }
            }
        }

        const auto it = State->FunctionsDescription.find(key);
        if (it != State->FunctionsDescription.end() && it->ValidateRowTypes) {
            const auto error = it->ValidateRowTypes(inputType, outputType);
            if (!error.empty()) {
                ctx.AddError(TIssue(ctx.GetPosition(input.Pos()), error));
                return TStatus::Error;
            }
        }
        return TStatus::Ok;
    }

    TStatus HandleSettings(const TExprNode::TPtr& input, TExprContext& ctx) {
        input->SetTypeAnn(ctx.MakeType<TStreamExprType>(ctx.MakeType<TDataExprType>(EDataSlot::String)));
        return TStatus::Ok;
    }

private:
    TDqFunctionState::TPtr State;
};
} // namespace

THolder<TVisitorTransformerBase> CreateDqFunctionTypeAnnotation(TDqFunctionState::TPtr state) {
    return MakeHolder<TDqFunctionTypeAnnotationTransformer>(state);
}

}