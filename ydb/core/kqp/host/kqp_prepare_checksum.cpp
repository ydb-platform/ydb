#include "kqp_host_impl.h"

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <ydb/core/kqp/query_data/kqp_query_data.h>
#include <ydb/core/kqp/query_plan/query_plan.h>

#include <ydb/library/mkql_proto/mkql_proto.h>

#include <yql/essentials/providers/common/mkql/yql_type_mkql.h>

namespace NKikimr::NKqp {

IKqpRunner::TQueryResult PrepareChecksumPublication(
    NYql::TKikimrSessionContext& session, const TString& cluster, const NYql::NNodes::TKiDataQueryBlocks& blocks, NYql::TExprContext& ctx) {
    using namespace NYql;

    auto& query = session.Query();
    auto& prepared = *query.PreparingQuery;
    auto& physical = *prepared.MutablePhysicalQuery();
    if (physical.TransactionsSize() != 1 || physical.ResultBindingsSize() || blocks.ArgCount() != 1 || blocks.Arg(0).Results().Size() != 1 ||
        blocks.Arg(0).Effects().ArgCount()) {
        ctx.AddError(TIssue(ctx.GetPosition(blocks.Pos()), "Checksum publication requires a standalone statement"));
        return NCommon::ResultFromErrors<IKqpRunner::TQueryResult>(ctx.IssueManager.GetIssues());
    }

    switch (query.Type) {
        case EKikimrQueryType::Dml:
            physical.SetType(NKqpProto::TKqpPhyQuery::TYPE_DATA);
            break;
        case EKikimrQueryType::Scan:
            physical.SetType(NKqpProto::TKqpPhyQuery::TYPE_SCAN);
            break;
        case EKikimrQueryType::Query:
            physical.SetType(NKqpProto::TKqpPhyQuery::TYPE_QUERY);
            break;
        case EKikimrQueryType::Script:
            physical.SetType(NKqpProto::TKqpPhyQuery::TYPE_SCRIPT);
            break;
        default:
            YQL_ENSURE(false, "Unexpected checksum query type");
    }
    physical.SetEnableOlapSink(session.Config().GetEnableOlapSink());
    physical.SetEnableHtapTx(session.Config().GetEnableHtapTx());
    physical.SetDefaultTxMode(session.Config().DefaultTxMode.Get().GetOrElse(NKqpProto::ISOLATION_LEVEL_UNDEFINED));
    for (auto& op : TableOperationsToProto(blocks.Arg(0).Operations(), ctx)) {
        const auto& table = session.Tables().ExistingTable(cluster, op.GetTable());
        TableDescriptionToTableInfo(table, static_cast<TYdbOperation>(op.GetOperation()), *physical.MutableTableInfos());
        *physical.AddTableOps() = std::move(op);
    }

    // Use the annotated CHECKSUM TABLE row for both prepare metadata and execution.
    // The publisher runs the aggregate at its checkpoint, so this transaction has no DQ stages.
    const auto result = blocks.Arg(0).Results().Item(0);
    const auto* rowType = result.Value().Ref().GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    auto hasField = [&](TStringBuf name, NUdf::EDataSlot slot) {
        const auto* type = rowType->FindItemType(name);
        return type && type->GetKind() == ETypeAnnotationKind::Data && type->Cast<TDataExprType>()->GetSlot() == slot;
    };
    if (rowType->GetSize() != 4 || !hasField("version", NUdf::EDataSlot::Uint32) || !hasField("algorithm", NUdf::EDataSlot::Utf8) ||
        !hasField("count", NUdf::EDataSlot::Uint64) || !hasField("hash", NUdf::EDataSlot::String)) {
        return NCommon::ResultFromError<IKqpRunner::TQueryResult>("Invalid checksum publication result type", ctx.GetPosition(result.Pos()));
    }
    auto guard = query.QueryData->TypeEnv().BindAllocator();
    NMiniKQL::TTypeBuilder builder(query.QueryData->TypeEnv());
    auto* row = static_cast<NMiniKQL::TStructType*>(NCommon::BuildType(result.Pos(), *rowType, builder));
    auto& tx = *physical.MutableTransactions(0);
    auto& output = *tx.AddResults();
    NMiniKQL::ExportTypeToProto(row, *output.MutableItemType());
    output.SetIsStream(true);
    output.SetQueryResultIndex(0);

    auto& binding = *physical.AddResultBindings();
    binding.MutableTxResultBinding()->SetTxIndex(0);
    binding.MutableTxResultBinding()->SetResultIndex(0);
    auto addColumn = [&](ui32 index) {
        const auto& field = output.GetItemType().GetStruct().GetMember(index);
        auto* column = binding.MutableResultSetMeta()->add_columns();
        column->set_name(field.GetName());
        NMiniKQL::ExportTypeToProto(row->GetMemberType(index), *column->mutable_type());
    };
    if (result.Columns().Size()) {
        for (const auto& name : result.Columns()) {
            output.AddColumnHints(name.StringValue());
            addColumn(row->GetMemberIndex(name.Value()));
        }
    } else {
        for (ui32 i = 0; i < row->GetMembersCount(); ++i) {
            addColumn(i);
        }
    }

    tx.SetPlan(R"({"Plans":[{"PlanNodeId":1,"Node Type":"PublishChecksum"}]})");
    physical.SetQueryPlan(SerializeTxPlans({ tx.GetPlan() }));
    physical.SetQueryAst(KqpExprToPrettyString(blocks.Ref(), ctx));
    prepared.SetVersion(NKikimrKqp::TPreparedQuery::VERSION_PHYSICAL_V1);
    IKqpRunner::TQueryResult success;
    success.SetSuccess();
    return success;
}

}   // namespace NKikimr::NKqp
