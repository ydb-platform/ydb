#include <ydb/core/kqp/opt/physical/kqp_opt_phy_olap_filter.h>
#include <ydb/core/kqp/opt/physical/predicate_collector.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

namespace NKikimr::NKqp {

namespace {

using namespace NYql::NNodes;
using namespace NKikimr;
using namespace NKikimr::NKqp;

// The input of the map without the filter the column shard could not run, which stays between the map and the read.
IOperator* SkipRemainingFilter(IOperator* input) {
    return input->Kind == EOperator::Filter ? input->GetChildren().front() : input;
}

// Return the Replicate output for a shared read, or null for other inputs.
TOpReplicate* GetSharedReadReplicateOutput(IOperator* input) {
    if (input->Kind != EOperator::Replicate) {
        return nullptr;
    }
    auto& replicateOutput = CastOperator<TOpReplicate>(*input);
    return replicateOutput.GetInput()->Kind == EOperator::Source ? &replicateOutput : nullptr;
}

// The map can read directly, through a remaining filter, or through a Replicate output.
IOperator* GetReadUnderMap(IOperator* input) {
    if (auto* replicateOutput = GetSharedReadReplicateOutput(input)) {
        return replicateOutput->GetInput().Get();
    }
    return SkipRemainingFilter(input);
}

bool HasOlapProjections(const TExprNode::TPtr& lambda) {
    return lambda && FindNode(lambda, [](const TExprNode::TPtr& node) { return !!TMaybeNode<TKqpOlapProjections>(node); });
}

// Whether `body` reads `column` of the row `arg` other than through `projection`. Both uses can share one Member node, so
// the projection is cut out of the body before the search instead of counting the members.
bool ReadsColumnBesideProjection(const TExprNode::TPtr& body, const TExprNode& projection, const TExprNode& arg, const TString& column,
                                 TExprContext& ctx) {
    const auto rest = ctx.ReplaceNode(TExprNode::TPtr(body), projection, ctx.NewCallable(projection.Pos(), "Void", {}));
    return !!FindNode(rest, [&](const TExprNode::TPtr& node) {
        return node->IsCallable("Member") && node->HeadPtr().Get() == &arg && node->Tail().Content() == column;
    });
}

// The member of the row a projection candidate reads, see IsSuitableToCollectProjection.
TCoMember GetProjectionMember(const TExprNode& projection) {
    return TExprBase(projection.ChildPtr(0)).Cast<TCoMember>();
}

bool IsSuitableToPushProjectionToColumnTables(IOperator* input) {
    if (input->Kind != EOperator::Map) {
        return false;
    }

    const auto map = CastOperator<TOpMap>(input);
    const auto maybeRead = GetReadUnderMap(map->GetInput().Get());
    return ((maybeRead->Kind == EOperator::Source) && (CastOperator<TOpRead>(maybeRead)->GetTableStorageType() == NYql::EStorageType::ColumnStorage) &&
            map->GetTypeAnn());
}

} // anonymous namespace

bool TPushOlapProjectionRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Map &&
        GetReadUnderMap(input->GetChildren().front())->Kind == EOperator::Source;
}

TIntrusivePtr<IOperator> TPushOlapProjectionRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    if (!(ctx.KqpCtx.Config->HasOptEnableOlapPushdown() && ctx.KqpCtx.Config->GetEnableOlapPushdownProjections())) {
        return input;
    }

    if (!IsSuitableToPushProjectionToColumnTables(input.get())) {
        return input;
    }

    const auto map = CastOperator<TOpMap>(input);
    TIntrusivePtr<TOpFilter> filter;
    if (map->GetInput()->Kind == EOperator::Filter) {
        filter = CastOperator<TOpFilter>(map->GetInput());
    }
    auto* replicateOutput = GetSharedReadReplicateOutput(map->GetInput().Get());
    const auto read = CastOperator<TOpRead>(GetReadUnderMap(map->GetInput().Get()));
    // A shared read takes the projections of one consumer: those of another would nest in its program.
    if (replicateOutput && HasOlapProjections(read->OlapFilterLambda)) {
        return input;
    }
    // Non-primary Replicate outputs have their own column IDs. Build projections using
    // the read's IDs, then translate references back to the output's IDs.
    TSubstitutions toRead;
    TSubstitutions fromRead;
    if (replicateOutput && !replicateOutput->IsPrimary()) {
        for (const auto& [source, output] : replicateOutput->GetRebindings().Items()) {
            toRead.Add(output, source);
            fromRead.Add(source, output);
        }
    }
    TMapIUs mapElements;
    for (const auto& [output, element] : map->GetMapElements().Items()) {
        mapElements.Add(output, TMapElement(element.GetExpression().ApplyRenames(toRead)));
    }
    // Preserve the input's IU-ID atoms and row-schema fields during construction.
    const TPushdownOptions pushdownOptions(false, false, /*StripAliasPrefixForColumnName=*/false);

    TVector<std::pair<TString, TExprNode::TPtr>> olapOperationsForProjections;
    auto memberPred = [](const TExprNode::TPtr& node) -> bool { return !!TMaybeNode<TCoMember>(node); };
    THashSet<TString> projectionMembers;
    // As in the old optimizer, a projection cannot overwrite a column the remaining filter still reads.
    THashSet<TString> predicateMembers;
    if (filter) {
        for (const auto id : filter->GetFilterExpression().GetRawInputIUs()) {
            predicateMembers.insert(ToString(id));
        }
    }
    THashSet<TString> notSuitableToPushMembers;
    // OLAP projection overwrites the source field. An implicit pass-through
    // or an explicit copy still needs its original value and type.
    auto passthrough = GetLiveOut(map.Get());
    if (replicateOutput) {
        passthrough.IntersectWith(replicateOutput->GetOutputIUs());
        passthrough = replicateOutput->MapToInput(passthrough);
    } else {
        passthrough.IntersectWith(read->GetOutputIUs());
    }
    for (const auto id : passthrough) {
        notSuitableToPushMembers.insert(ToString(id));
    }
    for (const auto& [id, element] : mapElements.Items()) {
        if (element.IsColumnAccess()) {
            notSuitableToPushMembers.insert(ToString(element.GetColumnAccess()));
        }
    }
    if (replicateOutput) {
        // A projection can overwrite a shared column only if no other Replicate output uses it.
        for (auto* other : replicateOutput->GetReplicate().GetOutputs()) {
            if (other != replicateOutput) {
                for (const auto id : other->MapToInput(GetLiveOut(other))) {
                    notSuitableToPushMembers.insert(ToString(id));
                }
            }
        }
    }
    ui32 nextMemberId = 0;

    TVector<std::tuple<TString, TExprNode::TPtr, TExprNode::TPtr, TExprNode::TPtr>> projectionCandidates;
    TVector<TInfoUnitId> inMapIds;
    // Iterate over map elements and try to find an expression to push down to column shard.
    for (const auto output : mapElements.Keys()) {
        const auto& mapElement = *mapElements.Find(output);
        if (!mapElement.IsColumnAccess()) {
            const auto lambda = TCoLambda(mapElement.GetExpression().Node);
            const auto& arg = lambda.Args().Arg(0).Ref();
            auto body = lambda.Body().Ptr();
            if (!CollectOlapOperationForProjection(body, arg, predicateMembers, projectionMembers, projectionCandidates, nextMemberId, ctx.ExprCtx,
                                                   pushdownOptions)) {
                auto members = FindNodes(body, memberPred);
                for (const auto& member : members) {
                    notSuitableToPushMembers.insert(TString(TExprBase(member).Cast<TCoMember>().Name()));
                }
            } else {
                inMapIds.push_back(output);
                // The first projection of a column overwrites it, so no expression may read the column beside a
                // projection, as in IF(c IS NULL, "none", JSON_VALUE(c, "$.a")). The other projections of the column
                // add a column each.
                const auto& [colName, projection, replace, olapOperation] = projectionCandidates.back();
                const TString column(GetProjectionMember(*projection).Name().Value());
                if (ReadsColumnBesideProjection(body, *projection, arg, column, ctx.ExprCtx)) {
                    notSuitableToPushMembers.insert(column);
                }
                // The outputs of a shared read do not pass a column added to the read. That projection stays in compute
                // and reads the stored column, so the first projection may not overwrite it.
                if (replicateOutput && colName != column) {
                    notSuitableToPushMembers.insert(colName);
                    notSuitableToPushMembers.insert(column);
                }
            }
        }
    }

    if (projectionCandidates.empty()) {
        return input;
    }

    ui32 projectionIndex = 0;
    TMapIUs newMapElements;
    // The elements which read the projections, kept apart when they have to move below the remaining filter.
    TMapIUs projectedElements;
    // The columns the projections add to the read.
    TUnorderedIUs computedColumns;
    for (const auto output : mapElements.Keys()) {
        TMapElement mapElement = *map->GetMapElements().Find(output);
        bool projected = false;
        if (projectionIndex < inMapIds.size() && inMapIds[projectionIndex] == output) {
            const auto& [colName, projection, replace, olapOperation] = projectionCandidates[projectionIndex++];
            if (!notSuitableToPushMembers.count(colName)) {
                auto projectionColumn = colName;
                auto projectionReplace = replace;
                // Another projection overwrites the column, so this one adds a column to the read, with a new ID. The
                // read program names its field as the old optimizer does, see TPhysicalSourceBuilder.
                const auto member = GetProjectionMember(*projection);
                if (colName != member.Name().Value()) {
                    const auto id = props.InfoUnitRegistry.AddGenerated("olap_projection");
                    computedColumns.Add(id);
                    projectionColumn = ToString(id);
                    // clang-format off
                    projectionReplace = Build<TCoMember>(ctx.ExprCtx, projection->Pos())
                        .Struct(member.Struct())
                        .Name().Build(projectionColumn)
                    .Done().Ptr();
                    // clang-format on
                }
                olapOperationsForProjections.emplace_back(projectionColumn, olapOperation);
                // Replace old expression with new.
                auto oldLambda = TCoLambda(mapElements.Find(output)->GetExpression().Node);
                // clang-format off
                auto newLambda = Build<TCoLambda>(ctx.ExprCtx, projection->Pos())
                    .Args({"arg"})
                    .Body<TExprApplier>()
                        .Apply(TExprBase(ctx.ExprCtx.ReplaceNode(oldLambda.Body().Ptr(), *projection, projectionReplace)))
                        .With(oldLambda.Args().Arg(0), "arg")
                    .Build()
                .Done().Ptr();
                // clang-format on
                mapElement = TMapElement(TExpression(newLambda, &ctx.ExprCtx, &props).ApplyRenames(fromRead));
                projected = true;
            }
        }
        (projected && filter ? projectedElements : newMapElements).Add(output, std::move(mapElement));
    }

    if (olapOperationsForProjections.empty()) {
        return input;
    }

    TVector<TExprBase> projections;
    for (const auto& [columnName, olapOperation] : olapOperationsForProjections) {
        // clang-format off
        auto olapProjection = Build<TKqpOlapProjection>(ctx.ExprCtx, olapOperation->Pos())
            .OlapOperation(olapOperation)
            .ColumnName().Build(columnName)
        .Done();
        // clang-format on
        projections.push_back(olapProjection);
    }

    const auto olapProcess =
        read->OlapFilterLambda ? TCoLambda(read->OlapFilterLambda) :
            // clang-format off
            Build<TCoLambda>(ctx.ExprCtx, read->Pos)
                .Args({"arg_0"})
                .Body("arg_0")
            .Done();
            // clang-format on

    // clang-format off
    auto olapProjections = Build<TKqpOlapProjections>(ctx.ExprCtx, olapProcess.Pos())
        .Input(olapProcess.Body())
        .Projections()
            .Add(projections)
        .Build()
    .Done();
    // clang-format on

    // clang-format off
    auto newLambda = Build<TCoLambda>(ctx.ExprCtx, olapProcess.Pos())
        .Args({"arg"})
        .Body<TExprApplier>()
            .Apply(olapProjections)
            .With(olapProcess.Args().Arg(0), "arg")
        .Build()
    .Done().Ptr();
    // clang-format on

    YQL_CLOG(TRACE, ProviderKqp) << "Pushed OLAP projection: " << KqpExprToPrettyString(TExprBase(newLambda), ctx.ExprCtx, ctx.KqpCtx.Config->GetEnableCompilerOptimizations());

    auto readColumns = read->GetColumns();
    readColumns.UnionWith(computedColumns);
    TIntrusivePtr<IOperator> newInput = MakeIntrusive<TOpRead>(
        read->Alias, std::move(readColumns), read->StorageType, read->TableCallable, newLambda, read->Limit,
        read->RangeInfo, read->OriginalPredicate, read->SortDir, read->Props, read->Pos, read->RequireSortedRead);
    if (replicateOutput) {
        // All Replicate outputs now use the updated read.
        replicateOutput->GetReplicate().SetInput(std::move(newInput));
        return MakeIntrusive<TOpMap>(map->GetInput(), map->Pos, newMapElements);
    }
    if (filter) {
        // A projection replaces its source column in the read, with the type of the projection. The filter is typed over the
        // stored column, so the elements which read the projections move below it, onto the read: as in the old optimizer,
        // the column shard computes them before the remaining filter.
        newInput = MakeIntrusive<TOpMap>(newInput, map->Pos, std::move(projectedElements));
        newInput = MakeIntrusive<TOpFilter>(newInput, filter->Pos, filter->Props, filter->GetFilterExpression(), filter->PartiallyPushedDown);
    }
    return MakeIntrusive<TOpMap>(newInput, map->Pos, newMapElements);
}

} // namespace NKikimr::NKqp
