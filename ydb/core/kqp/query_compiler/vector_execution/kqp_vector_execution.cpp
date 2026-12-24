#include "kqp_vector_execution.h"

#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYql;
using namespace NYql::NNodes;
using TProjection = NKqpProto::TKqpPhyVectorExecution::TProjection;
using TProjectedColumns = THashMap<TStringBuf, TProjection>;

constexpr ui32 SearchStageIndex = 1;

bool IsMember(const TExprNode& node, const TExprNode* row, TStringBuf name) {
    return node.IsCallable("Member") && node.ChildrenSize() == 2
        && node.Child(0) == row && node.Child(1)->IsAtom(name);
}

bool CompileSortKey(const TExprNode& direction, const TExprNode& expression, const TExprNode* row,
    const NKqpProto::TKqpPhyCnVectorSearch& search, NKqpProto::TKqpPhyVectorExecution& plan)
{
    if (!direction.IsCallable("Bool") || direction.ChildrenSize() != 1) {
        return false;
    }

    const bool ascending = direction.Child(0)->IsAtom("true");
    const bool descending = direction.Child(0)->IsAtom("false");
    const auto& scoreColumn = search.GetScoreColumnName();
    const bool directScore = IsMember(expression, row, scoreColumn);
    using TIndexSettings = Ydb::Table::VectorIndexSettings;
    switch (search.GetIndexSettings().metric()) {
        case TIndexSettings::DISTANCE_EUCLIDEAN:
        case TIndexSettings::DISTANCE_MANHATTAN:
            return ascending && directScore;
        case TIndexSettings::SIMILARITY_INNER_PRODUCT:
            return descending && directScore;
        case TIndexSettings::DISTANCE_COSINE:
        case TIndexSettings::SIMILARITY_COSINE:
            if (ascending && (expression.IsCallable("Sub") || expression.IsCallable("-")) && expression.ChildrenSize() == 2
                && expression.Child(0)->IsCallable("Float") && expression.Child(0)->ChildrenSize() == 1
                && expression.Child(0)->Child(0)->IsAtom("1") && IsMember(*expression.Child(1), row, scoreColumn)) {
                plan.SetSortByCosineDistance(true);
                return true;
            }
            return descending && directScore;
        default:
            return false;
    }
}

bool CompileTarget(const TExprNode& node, NKqpProto::TKqpPhyVectorExecution& plan) {
    const TExprNode* value = &node;
    if (node.IsCallable("Member") && node.ChildrenSize() == 2) {
        value = node.Child(0);
        const TTypeAnnotationNode* type = value->GetTypeAnn();
        if (type->GetKind() == ETypeAnnotationKind::Optional) {
            plan.SetTargetStructOptional(true);
            type = type->Cast<TOptionalExprType>()->GetItemType();
        }
        if (type->GetKind() != ETypeAnnotationKind::Struct) {
            return false;
        }
        const auto* structType = type->Cast<TStructExprType>();
        const auto index = structType->FindItem(node.Child(1)->Content());
        if (!index) {
            return false;
        }
        plan.SetTargetMemberIndex(*index);
    }
    if (value->IsCallable("Parameter")) {
        plan.MutableTarget()->MutableParamValue()->SetParamName(TString(value->Child(0)->Content()));
        return true;
    }
    if (value->IsCallable("String") && !plan.HasTargetMemberIndex()) {
        auto* literal = plan.MutableTarget()->MutableLiteralValue();
        literal->mutable_type()->set_type_id(Ydb::Type::STRING);
        literal->mutable_value()->set_bytes_value(TString(value->Child(0)->Content()));
        return true;
    }
    return false;
}

bool CompileProjectionColumn(const TExprNode& expression, const TExprNode* row,
    const NKqpProto::TKqpPhyCnVectorSearch& search, TProjection& output)
{
    const auto* value = &expression;
    if (value->IsCallable("SafeCast") && value->ChildrenSize() == 2) {
        // All supported integer values fit their decimal string.
        const TTypeAnnotationNode* from = value->Child(0)->GetTypeAnn();
        const TTypeAnnotationNode* to = value->GetTypeAnn();
        if (from->GetKind() != ETypeAnnotationKind::Data || to->GetKind() != ETypeAnnotationKind::Data
            || to->Cast<TDataExprType>()->GetSlot() != NUdf::EDataSlot::String) {
            return false;
        }
        const auto slot = from->Cast<TDataExprType>()->GetSlot();
        if (slot != NUdf::EDataSlot::Int64 && slot != NUdf::EDataSlot::Uint64) {
            return false;
        }
        output.SetIntegerToString(true);
        output.SetSignedInteger(slot == NUdf::EDataSlot::Int64);
        value = value->Child(0);
    }

    const TTypeAnnotationNode* type = value->GetTypeAnn();
    if (type->GetKind() == ETypeAnnotationKind::Optional) {
        type = type->Cast<TOptionalExprType>()->GetItemType();
    }
    if (type->GetKind() != ETypeAnnotationKind::Data) {
        return false;
    }
    const auto slot = type->Cast<TDataExprType>()->GetSlot();
    if (slot != NUdf::EDataSlot::Uint64 && slot != NUdf::EDataSlot::Int64 && slot != NUdf::EDataSlot::Float) {
        return false;
    }
    for (ui32 i = 0; i < search.ColumnsSize(); ++i) {
        if (IsMember(*value, row, search.GetColumns(i))) {
            output.SetSourceIndex(i);
            return true;
        }
    }
    return false;
}

bool CompileProjection(const TExprNode& expression, const TExprNode* row, const TProjectedColumns* projected,
    const NKqpProto::TKqpPhyCnVectorSearch& search, NKqpProto::TKqpPhyVectorExecution& plan)
{
    const TTypeAnnotationNode* resultType = expression.GetTypeAnn();
    if (!expression.IsCallable("AsStruct") || resultType->GetKind() != ETypeAnnotationKind::Struct) {
        return false;
    }
    const auto* structType = resultType->Cast<TStructExprType>();
    for (const auto* member : structType->GetItems()) {
        const TExprNode* value = nullptr;
        for (const auto& item : expression.Children()) {
            if (item->Child(0)->IsAtom(member->GetName())) {
                value = item->Child(1);
                break;
            }
        }
        if (!value) {
            return false;
        }
        auto* output = plan.AddProjection();
        if (projected) {
            if (!value->IsCallable("Member") || value->ChildrenSize() != 2 || value->Child(0) != row) {
                return false;
            }
            const auto it = projected->find(value->Child(1)->Content());
            if (it == projected->end()) {
                return false;
            }
            *output = it->second;
        } else if (!CompileProjectionColumn(*value, row, search, *output)) {
            return false;
        }
    }
    return plan.ProjectionSize() > 0;
}

bool IsSingleRowMap(const TExprNode& node) {
    return (node.IsCallable("Map") || node.IsCallable("OrderedMap")) && node.ChildrenSize() == 2
        && node.Child(1)->IsLambda() && node.Child(1)->Child(0)->ChildrenSize() == 1;
}

bool CompileMappedSort(const TExprNode& top, const TExprNode* searchInput, const NKqpProto::TKqpPhyCnVectorSearch& search,
    NKqpProto::TKqpPhyVectorExecution& plan, TProjectedColumns& columns)
{
    const auto& input = *top.Child(0);
    const auto& key = *top.Child(3);
    const auto& selector = *key.Child(1);
    if (!IsSingleRowMap(input) || input.Child(0) != searchInput
        || !selector.IsCallable("Member") || selector.ChildrenSize() != 2
        || selector.Child(0) != key.Child(0)->Child(0)) {
        return false;
    }
    const auto& lambda = *input.Child(1);
    const auto& mapped = *lambda.Child(1);
    if (!mapped.IsCallable("AsStruct")) {
        return false;
    }
    const auto* row = lambda.Child(0)->Child(0);
    const auto name = selector.Child(1)->Content();
    // The optimizer materializes a computed sort key in a Map below TopSort.
    // Validate every other expression in the Map before removing that stage program.
    bool foundSortKey = false;
    for (const auto& item : mapped.Children()) {
        if (item->Child(0)->IsAtom(name)) {
            if (!CompileSortKey(*top.Child(2), *item->Child(1), row, search, plan) || !plan.GetSortByCosineDistance()) {
                return false;
            }
            foundSortKey = true;
        } else if (!CompileProjectionColumn(*item->Child(1), row, search, columns[item->Child(0)->Content()])) {
            return false;
        }
    }
    return foundSortKey;
}

bool HasSupportedResultStage(const TKqpPhysicalTx& tx, const NKqpProto::TKqpPhyTx& proto) {
    const auto& result = proto.GetResults(0).GetConnection();
    if (result.GetOutputIndex() != 0) {
        return false;
    }
    if (proto.StagesSize() == 2) {
        return result.GetStageIndex() == SearchStageIndex && proto.GetStages(SearchStageIndex).GetIsSinglePartition();
    }

    constexpr ui32 collectorIndex = SearchStageIndex + 1;
    const auto& collector = proto.GetStages(collectorIndex);
    if (result.GetStageIndex() != collectorIndex || collector.InputsSize() != 1) {
        return false;
    }
    const auto& input = collector.GetInputs(0);
    const auto program = tx.Stages().Item(collectorIndex).Program();
    return input.HasUnionAll() && input.GetStageIndex() == SearchStageIndex && input.GetOutputIndex() == 0
        && program.Args().Size() == 1 && program.Body().Raw() == program.Args().Arg(0).Raw();
}

} // namespace

void TryCompileVectorExecution(const NYql::NNodes::TKqpPhysicalTx& tx, NKqpProto::TKqpPhyTx& proto) {
    if (proto.GetType() != NKqpProto::TKqpPhyTx::TYPE_GENERIC || proto.GetHasEffects()
        || (proto.StagesSize() != 2 && proto.StagesSize() != 3)
        || proto.ResultsSize() != 1 || !proto.GetResults(0).GetIsStream() || proto.GetResults(0).GetCanSkipChannel()
        || !HasSupportedResultStage(tx, proto)) {
        return;
    }
    // Match a singleton vector feeding vector search with TopSort and projection.
    // The result can come directly from the single-partition search stage or through an identity collector.
    for (const auto& stage : proto.GetStages()) {
        if (stage.SourcesSize() || stage.SinksSize() || stage.OutputTransformsSize()
            || stage.TableOpsSize() || stage.GetIsEffectsStage() || stage.WasmUdfModulesSize()
            || !stage.GetSecureParams().empty() || !stage.GetStageControlPlaneActors().empty()) {
            return;
        }
    }
    const auto& source = proto.GetStages(0);
    const auto& stage = proto.GetStages(SearchStageIndex);
    if (source.InputsSize() || stage.InputsSize() != 1
        || !stage.GetInputs(0).HasVectorSearch() || stage.GetInputs(0).GetStageIndex() != 0
        || stage.GetInputs(0).GetOutputIndex() != 0) {
        return;
    }
    const auto& search = stage.GetInputs(0).GetVectorSearch();
    if (search.GetHasPrefix() || !search.HasScoreColumnName()
        || search.GetIndexSettings().vector_type() != Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT) {
        return;
    }
    const auto sourceProgram = tx.Stages().Item(0).Program();
    const auto searchProgram = tx.Stages().Item(SearchStageIndex).Program();
    if (sourceProgram.Args().Size() || searchProgram.Args().Size() != 1) {
        return;
    }
    const TExprNode* target = sourceProgram.Body().Raw();
    if (!target->IsCallable("ToStream") || !target->Child(0)->IsCallable("Just")) {
        return;
    }
    target = target->Child(0)->Child(0);
    if (!target->IsCallable("AsStruct") || target->ChildrenSize() != 1) {
        return;
    }
    target = target->Child(0)->Child(1);
    const TTypeAnnotationNode* targetType = target->GetTypeAnn();
    if (targetType->GetKind() == ETypeAnnotationKind::Optional) {
        targetType = targetType->Cast<TOptionalExprType>()->GetItemType();
    }
    if (targetType->GetKind() != ETypeAnnotationKind::Data
        || targetType->Cast<TDataExprType>()->GetSlot() != NUdf::EDataSlot::String) {
        return;
    }
    NKqpProto::TKqpPhyVectorExecution plan;
    plan.SetSearchStageIndex(SearchStageIndex);
    if (!CompileTarget(*target, plan)) {
        return;
    }
    const auto* body = searchProgram.Body().Raw();
    if (!IsSingleRowMap(*body)) {
        return;
    }
    const auto* top = body->Child(0);
    const auto* projection = body->Child(1);
    if (!top->IsCallable("TopSort") || top->ChildrenSize() != 4) {
        return;
    }
    const auto* sortKey = top->Child(3);
    if (!sortKey->IsLambda() || sortKey->Child(0)->ChildrenSize() != 1) {
        return;
    }
    const auto* input = searchProgram.Args().Arg(0).Raw();
    const bool directSort = top->Child(0) == input;
    TProjectedColumns projected;
    if (directSort
            ? !CompileSortKey(*top->Child(2), *sortKey->Child(1), sortKey->Child(0)->Child(0), search, plan)
            : !CompileMappedSort(*top, input, search, plan, projected)) {
        return;
    }
    // Match LIMIT structurally to prevent truncating a different window.
    NKqpProto::TKqpPhyValue limit;
    if (top->Child(1)->IsCallable("Parameter")) {
        limit.MutableParamValue()->SetParamName(TString(top->Child(1)->Child(0)->Content()));
    } else if (top->Child(1)->IsCallable("Uint64")) {
        FillLiteralProto(TCoDataCtor(top->ChildPtr(1)), *limit.MutableLiteralValue());
    } else {
        return;
    }
    if (limit.SerializeAsString() != search.GetTopK().SerializeAsString()
        || !CompileProjection(*projection->Child(1), projection->Child(0)->Child(0),
            directSort ? nullptr : &projected, search, plan)) {
        return;
    }
    *proto.MutableVectorExecution() = std::move(plan);
}

} // namespace NKikimr::NKqp
