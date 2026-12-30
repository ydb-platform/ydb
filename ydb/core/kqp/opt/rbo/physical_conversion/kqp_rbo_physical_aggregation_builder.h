#pragma once
#include "kqp_rbo_physical_op_builder.h"
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/utils/log/log.h>

using namespace NYql::NNodes;
using namespace NKikimr;
using namespace NKikimr::NKqp;

// This class represents a physical builder for OpAggregate, it emits a physical aggreation based on a given OpAggregate.
class TPhysicalAggregationBuilder: public TPhysicalUnaryOpBuilderWithMemLimit {
    // Internal representation of physical aggregation traits.
    struct TPhysicalAggregationTraits {
        TPhysicalAggregationTraits(const TString& aggFieldName, const TString& stateFieldName, const TString& originalColName, const TString& resultColName,
                                   const TString& aggFunc, const TTypeAnnotationNode* inputItemType, const TTypeAnnotationNode* outputItemType,
                                   bool unwrap = false)
            : AggFieldName(aggFieldName)
            , StateFieldName(stateFieldName)
            , OriginalColName(originalColName)
            , ResultColName(resultColName)
            , AggFunc(aggFunc)
            , InputItemType(inputItemType)
            , OutputItemType(outputItemType)
            , Unwrap(unwrap) {
        }

        TString AggFieldName;
        TString StateFieldName;
        TString OriginalColName;
        TString ResultColName;
        TString AggFunc;
        const TTypeAnnotationNode* InputItemType;
        const TTypeAnnotationNode* OutputItemType;
        std::optional<TString> InputAggFunc{std::nullopt};
        bool Unwrap;
    };

    // Internal representation of the decimal type.
    struct TDecimalType {
        TString Precision;
        TString Scale;
    };

public:
    TPhysicalAggregationBuilder(TOpAggregate& aggregate, TExprContext& ctx, TPositionHandle pos, const TPhysicalNames& names, bool pruneUnusedOutputs = false,
                                bool useBlocks = false, ui32 nativeVersion = 0)
        : TPhysicalUnaryOpBuilderWithMemLimit(ctx, pos, names)
        , Aggregate(aggregate)
        , PruneUnusedOutputs(pruneUnusedOutputs)
        , UseBlocks(useBlocks)
        , NativeVersion(nativeVersion) {
    }

    NPhysicalConvertionUtils::TStageBody BuildPhysicalOp(const NPhysicalConvertionUtils::TStageBody& input, std::optional<i64> memLimit) override;

private:
    // Following functions creates a 4 lambdas for physical aggregation:
    // 1) Extracts aggreation keys from input.
    TExprNode::TPtr BuildKeyExtractorLambda(const TVector<TString>& keyFields, const TVector<TString>& inputFields);
    // 2) Initializes initial state for aggregation for each new key.
    TExprNode::TPtr BuildInitHandlerLambda(const TVector<TString>& keyFields, const TVector<TString>& inputFields,
                                           const TVector<TPhysicalAggregationTraits>& aggTraitsList);
    // 3) Performs an aggregation.
    TExprNode::TPtr BuildUpdateHandlerLambda(const TVector<TString>& keyFields, const TVector<TString>& inputFields,
                                             const TVector<TPhysicalAggregationTraits>& aggTraitsList, bool isDistinct);
    // 4) Returns result after aggregation.
    TExprNode::TPtr BuildFinishHandlerLambda(const TVector<TString>& keyFields, const TVector<TPhysicalAggregationTraits>& aggTraitsList, bool isDistinct);
    TExprNode::TPtr BuildNativeMetadata(const TVector<TString>& keyFields, const TVector<TString>& inputFields,
        const TVector<TPhysicalAggregationTraits>& traits, const TExprNode& finish);
    // Build a map to fuse output from wide to narrow for aggregation.
    TExprNode::TPtr BuildNarrowMapForPhysicalAggregationOutput(TExprNode::TPtr input, const TVector<TString>& keyFields,
                                                               const TVector<TPhysicalAggregationTraits>& aggTraitsList,
                                                               const THashMap<TString, TString>& projectionMap, bool distinctAll, EOpPhase aggregationPhase);
    // Init state.
    TExprNode::TPtr BuildAvgAggregationInitialState(TExprNode::TPtr lambdaArg, const TTypeAnnotationNode* typeNode);
    TExprNode::TPtr BuildAvgAggregationInitialStateForOptionalType(TExprNode::TPtr lambdaArg, const TTypeAnnotationNode* typeNode);
    TExprNode::TPtr BuildCountAggregationInitialState();
    TExprNode::TPtr BuildCountAggregationInitialStateForOptionalType(TExprNode::TPtr lambdaArg);
    TExprNode::TPtr BuildSumAggregationInitialState(TExprNode::TPtr lambdaArg, const TTypeAnnotationNode* typeNode);
    TExprNode::TPtr BuildVarianceAggregationInitialState(TExprNode::TPtr lambdaArg, const TTypeAnnotationNode* typeNode);
    TExprNode::TPtr BuildVarianceAggregationInitialStateOptionalType(TExprNode::TPtr lambdaArg, const TTypeAnnotationNode* typeNode);

    // Update state.
    TExprNode::TPtr BuildAvgAggregationUpdateState(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaFieldState, const TTypeAnnotationNode* typeNode);
    TExprNode::TPtr BuildAvgAggregationUpdateStateForOptionalType(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField,
                                                                  const TTypeAnnotationNode* typeNode);
    TExprNode::TPtr BuildCountAggregationUpdateState(TExprNode::TPtr lambdaArgState);
    TExprNode::TPtr BuildCountAggregationUpdateStateForOptionalType(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField);
    TExprNode::TPtr BuildSumAggregationUpdateState(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField, const TTypeAnnotationNode* itemType);
    TExprNode::TPtr BuildSomeAggregationUpdateState(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField, bool isOptional);
    TExprNode::TPtr BuildMinMaxByUpdateState(TExprNode::TPtr state, TExprNode::TPtr candidate, bool isMin, bool isOptional);
    TExprNode::TPtr BuildVarianceAggregationUpdateState(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField, const TTypeAnnotationNode* itemType);
    TExprNode::TPtr BuildVarianceAggregationUpdateStateOptionalType(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField,
                                                                    const TTypeAnnotationNode* itemType);

    // Finish state.
    TExprNode::TPtr BuildAvgAggregationFinishState(TExprNode::TPtr lambdaArgState, const TTypeAnnotationNode* typeNode);
    TExprNode::TPtr BuildAvgAggregationFinishStateForOptionalType(TExprNode::TPtr lambdaArgState, const TTypeAnnotationNode* typeNode);
    TExprNode::TPtr BuildVarianceAggregationFinishState(TExprNode::TPtr lambdaArgState, const TTypeAnnotationNode* typeNode);
    TExprNode::TPtr BuildVarianceAggregationFinishStateOptionalType(TExprNode::TPtr lambdaArgState, const TTypeAnnotationNode* typeNode);

    // Scalar aggregation wrapper.
    TExprNode::TPtr BuildCondenseForAggregationOutputWithEmptyKeys(TExprNode::TPtr input, const TVector<TPhysicalAggregationTraits>& traits,
                                                                   const THashMap<TString, TString>& projectionMap, EOpPhase aggregationPhase);
    // Compute helpers.
    TExprNode::TPtr BuildVarianceUpdateComputeIntermediate(TExprNode::TPtr lambdaArgField, TExprNode::TPtr prevCounter, TExprNode::TPtr mean,
                                                           TExprNode::TPtr aggState, const TTypeAnnotationNode* typeNode);
    TExprNode::TPtr BuildVarianceUpdateComputeFinal(TExprNode::TPtr fieldMean, TExprNode::TPtr fieldPrevCounter, TExprNode::TPtr fieldAggState,
                                                    TExprNode::TPtr stateMean, TExprNode::TPtr statePrevCounter, TExprNode::TPtr stateAggState);
    TExprNode::TPtr BuildVarianceFinishCompute(TExprNode::TPtr counter, TExprNode::TPtr aggState);

    // Heplers.
    TExprNode::TPtr GetNth(TExprNode::TPtr input, TString&& offset);
    TExprNode::TPtr GetDataTypeForSumAggregation(const TTypeAnnotationNode* itemType) const;
    TExprNode::TPtr CastToSumType(TExprNode::TPtr value, const TTypeAnnotationNode* itemType) const;
    TVector<TString> GetInputColumns() const;
    void BuildPhysicalAggregationTraits(const TVector<TString>& inputColumns, const TVector<TString>& keyFields, TVector<TString>& inputFields,
                                        TVector<TPhysicalAggregationTraits>& phyAggTraitsList, THashMap<TString, TString>& projectionMap);
    bool NeedToWrapWithCoalesce(const TPhysicalAggregationTraits& traits, EOpPhase aggregationPhase) const;
    TVector<TString> GetKeyFields() const;
    const TTypeAnnotationNode* GetAggregateInputType() const;
    THashMap<TString, const TTypeAnnotationNode*> GetIntermediateAggregationInputType() const;

    // Helpers for scalar aggregation.
    TExprNode::TPtr CreateNothingForEmptyInput(const TVector<TPhysicalAggregationTraits>& phyTraitsList);
    TExprNode::TPtr MapCondenseOutput(TExprNode::TPtr input, const TVector<TPhysicalAggregationTraits>& phyTraitsList,
                                      const THashMap<TString, TString>& projectionMap, EOpPhase aggregationPhase);

    TExprNode::TPtr GetDataTypeForAccumulator(const TTypeAnnotationNode* typeNode, bool keepOriginalPrecision = false) const;
    bool IsDecimalType(const TTypeAnnotationNode* typeNode) const;
    TDecimalType GetDecimalType(const TTypeAnnotationNode* typeNode) const;
    TExprNode::TPtr GetDecimalDataType(const TTypeAnnotationNode* typeNode, bool keepOriginalPrecision = false) const;
    bool IsScalarAggregation() const;

    // Holds an aggregate operator.
    TOpAggregate& Aggregate;
    const bool PruneUnusedOutputs;
    const bool UseBlocks;
    const ui32 NativeVersion;
    // This Map represents a simple physical aggregation functions.
    const THashMap<TString, TString> AggregationFunctionToAggregationCallable{{"sum", "AggrAdd"}, {"min", "AggrMin"}, {"max", "AggrMax"}};
    // The name of the physical aggregation.
    static constexpr TStringBuf PhysicalAggregationName = "DqPhyHashCombine";
};
