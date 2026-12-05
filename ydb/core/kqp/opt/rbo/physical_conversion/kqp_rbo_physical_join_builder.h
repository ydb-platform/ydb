#pragma once
#include "kqp_rbo_physical_op_builder.h"
#include "kqp_rbo_physical_convertion_utils.h"
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/utils/log/log.h>

using namespace NYql::NNodes;
using namespace NKikimr;
using namespace NKikimr::NKqp;

using TModifyKeysList = TVector<std::tuple<TCoAtom, TCoAtom, ui32, const TTypeAnnotationNode*>>;
enum EJoinSide { Right, Left, Both };

class TPhysicalJoinBuilder: public TPhysicalBinaryOpBuilderWithParams {
public:
    TPhysicalJoinBuilder(TOpJoin& join, TExprContext& ctx, TPositionHandle pos, const TPhysicalNames& names)
        : TPhysicalBinaryOpBuilderWithParams(ctx, pos, names)
        , Join(join) {
    }

    NPhysicalConvertionUtils::TStageBody BuildPhysicalOp(TExprNode::TPtr leftInput, TExprNode::TPtr rightInput, bool useBlockHashJoin, const TTypeAnnotationContext& typesCtx) override;

private:
    NPhysicalConvertionUtils::TStageBody BuildPhysicalJoin(TExprNode::TPtr leftInput, TExprNode::TPtr rightInput, bool useBlockHashJoin, bool useScalarHashJoin,
                                                           const TTypeAnnotationContext& typesCtx);
    TExprNode::TPtr BuildCrossJoin(TExprNode::TPtr leftInput, TExprNode::TPtr rightInput);
    void PrepareJoinKeys(TVector<TString>& leftJoinKeys, TVector<TString>& rightJoinKeys, TModifyKeysList& remapLeft, TModifyKeysList& remapRight,
                         THashMap<TString, TString>& leftColumnRemap, THashMap<TString, TString>& rightColumnRemap, TVector<TString>& leftJoinKeyRenames,
                         TVector<TString>& rightJoinKeyRenames, const bool outer,
                         const EJoinSide joinSide, const TTypeAnnotationContext& typesCtx);
    TExprNode::TPtr PrepareJoinSide(TExprNode::TPtr input, const TVector<TInfoUnitId>& colNames, TVector<TString>& joinKeys, const TModifyKeysList& remap,
                                    const bool filterNulls);
    TExprNode::TPtr SqueezeJoinInputToDict(TExprNode::TPtr input, const ui32 width, const TVector<ui32>& joinKeys, const bool withPayloads);
    TExprNode::TPtr BuildMapJoin(const TString& joinType, TExprNode::TPtr leftInput, TExprNode::TPtr rightInput, TVector<TCoAtom>& leftColumnIdxs, TVector<TCoAtom>& rightColumnIdxs,
                                 TVector<TCoAtom>& leftRenames, TVector<TCoAtom>& rightRenames, TVector<TCoAtom>& leftKeyColumnNames,
                                 TVector<TCoAtom>& rightKeyColumnNames);
    TExprNode::TPtr BuildGraceJoin(const TString& joinType, TExprNode::TPtr leftInput, TExprNode::TPtr rightInput, TVector<TCoAtom>& leftColumnIdxs, TVector<TCoAtom>& rightColumnIdxs,
                                   TVector<TCoAtom>& leftRenames, TVector<TCoAtom>& rightRenames, TVector<TCoAtom>& leftKeyColumnNames,
                                   TVector<TCoAtom>& rightKeyColumnNames);
    template <typename TJoinCore>
    TExprNode::TPtr BuildHashJoinCore(const TString& joinType, TExprNode::TPtr leftInput, TExprNode::TPtr rightInput,
                                       const TVector<TCoAtom>& leftKeyColumnIdxs, const TVector<TCoAtom>& rightKeyColumnIdsx,
                                       const TVector<TCoAtom>& leftKeyColumnNames, const TVector<TCoAtom>& rightKeyColumnNames,const TVector<TString>& leftInputColumns, const TVector<TString>& rightInputColumns, bool isReverseBlockJoin);
    void PrepareJoinFilters(TExprNode::TPtr& leftLambda, TExprNode::TPtr& rightLambda, TExprNode::TPtr& commonLambda, const TVector<TString>& leftInputColumns,
                            const TVector<TString>& rightInputColumns, const TString& joinType);

    TOpJoin& Join;
};
