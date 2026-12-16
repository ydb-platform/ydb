#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_utils.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

#include <yql/essentials/core/yql_expr_type_annotation.h>

namespace NKikimr::NKqp {

namespace {

using namespace NKikimr;
using namespace NKikimr::NKqp;

void FinalizeJoinPhysicalProps(TOpJoin& join, const TRBOContext& rboCtx) {
    auto& props = join.Props;
    const auto& config = *rboCtx.KqpCtx.Config;
    if (!props.JoinAlgo.has_value()) {
        const auto joinMode = config.GetHashJoinMode();
        switch (joinMode) {
            case NYql::NDq::EHashJoinMode::Map: {
                props.JoinAlgo = EJoinAlgoType::MapJoin;
                break;
            }
            default: {
                props.JoinAlgo = EJoinAlgoType::GraceJoin;
                break;
            }
        }
    }

    if (join.IsMarkJoin()) {
        // Only the block hash join has a mark, and the decorrelation builds a mark join only when it is enabled.
        Y_ENSURE(config.GetUseBlockHashJoin() && config.GetEnableBlockHashJoinMark(), "Mark joins are disabled");
        props.UseBlockHashJoin = true;
        // The mark of a row depends on every right row with its join keys, so a shuffle uses the join keys and
        // never the mark keys. Without join keys the right side is broadcast.
        const bool broadcast = join.JoinKeys.Items().empty() || props.JoinAlgo == EJoinAlgoType::MapJoin;
        props.JoinAlgo = broadcast ? EJoinAlgoType::MapJoin : EJoinAlgoType::GraceJoin;
        return;
    }

    const auto joinKind = GetValidJoinKind(join.JoinKind);
    if (joinKind == "Cross") {
        props.UseBlockHashJoin = config.GetUseBlockHashJoin() && config.GetUseBlockHashJoinForCross();
        if (props.UseBlockHashJoin) {
            props.JoinAlgo = EJoinAlgoType::GraceJoin;
        }
        return;
    }

    const auto joinAlgo = *props.JoinAlgo;
    props.UseBlockHashJoin = config.GetUseBlockHashJoin()
        && (joinAlgo == EJoinAlgoType::GraceJoin || joinAlgo == EJoinAlgoType::ReverseBlockJoin || joinAlgo == EJoinAlgoType::MapJoin)
        && (joinKind == "Inner" || joinKind == "Left" || joinKind == "LeftSemi" || joinKind == "LeftOnly");
}

// A shared Read feeds a consumer stage through a UnionAll connection, any other
// shared producer through a Map one.
TIntrusivePtr<TConnection> MakePortConnection(const IOperator& port, ui32 outputIndex) {
    const IOperator* producer = &port;
    while (producer->Kind == EOperator::Replicate) {
        producer = CastOperator<TOpReplicate>(*producer).GetReplicate().GetInput().Get();
    }
    if (producer->Kind == EOperator::Source) {
        return MakeIntrusive<TUnionAllConnection>(outputIndex);
    }
    return MakeIntrusive<TMapConnection>(outputIndex);
}

ui32 OutputIndex(const IOperator& input, TStageGraph& graph) {
    if (const auto index = GetReplicateOutputIndex(input)) {
        return graph.RegisterOutput(graph.GetStage(*input.Props.StageId), *index);
    }
    return graph.AllocateOutput(graph.GetStage(*input.Props.StageId));
}

bool AssignStage(IOperator* input, TRBOContext& ctx, TPlanProps& props);

// Preserve the requested hash order. A column can participate in comparisons
// at different types, so rebind each pair before TJoinIUs sorts the new IDs.
void RebindShuffleKeys(TOpJoin& join, const TJoinIUs::TPairs& converted) {
    auto& left = join.Props.LeftShuffleBy;
    auto& right = join.Props.RightShuffleBy;
    if (!left || !right) {
        return;
    }
    const auto& original = join.JoinKeys.Items();
    const auto& lhs = left->Items();
    const auto& rhs = right->Items();
    for (size_t i = 0; i < Max(lhs.size(), rhs.size()); ++i) {
        const auto it = std::ranges::find_if(original, [&](const TJoinKey& key) {
            return (lhs.empty() || (i < lhs.size() && lhs[i] == key.first)) &&
                   (rhs.empty() || (i < rhs.size() && rhs[i] == key.second));
        });
        if (it == original.end()) {
            // The request no longer names a join predicate. Use all key pairs.
            left.reset();
            right.reset();
            return;
        }
        const auto& key = converted[it - original.begin()];
        if (!lhs.empty()) {
            left->ReplaceAt(i, key.first);
        }
        if (!rhs.empty()) {
            right->ReplaceAt(i, key.second);
        }
    }
}

bool MaterializeJoinKeyCasts(TOpJoin& join, TRBOContext& ctx, TPlanProps& props) {
    // Only the comparison gets a new ID. Projections and later joins can
    // still reference the original value and its original distribution.
    auto& exprCtx = ctx.ExprCtx;
    auto castKey = [&](TMapIUs& casts, TInfoUnitId id, const TTypeAnnotationNode* type, const TTypeAnnotationNode* target) {
        if (IsSameAnnotation(RemoveOptionality(*type), RemoveOptionality(*target))) {
            return id;
        }
        const auto value = MakeColumnAccess(id, join.Pos, &exprCtx, &props);
        auto cast = exprCtx.NewCallable(join.Pos, "StrictCast", {value.GetExpressionBody(), ExpandType(join.Pos, *target, exprCtx)});
        const auto result = props.InfoUnitRegistry.AddGenerated("join_key_cast");
        casts.Add(result, TExpression(cast, &exprCtx, &props));
        return result;
    };

    TMapIUs leftCasts, rightCasts;
    auto keys = join.JoinKeys.Items();
    for (auto& key : keys) {
        const auto [left, right, common] = GetJoinKeyTypes(join, key, exprCtx, ctx.TypeCtx);
        // Unlike the legacy optimizer, New RBO cannot lower a join without
        // a common key type. Let optimizer fallback retry the original query.
        Y_ENSURE(common, "No common types for join keys.");
        key.first = castKey(leftCasts, key.first, left, common);
        key.second = castKey(rightCasts, key.second, right, common);
    }
    if (leftCasts.Keys().Empty() && rightCasts.Keys().Empty()) {
        return false;
    }

    auto makeMap = [&](TIntrusivePtr<IOperator> producer, TMapIUs casts) {
        auto map = MakeIntrusive<TOpMap>(std::move(producer), join.Pos, std::move(casts));
        map->ComputeMetadata(ctx, props);
        AssignStage(map.Get(), ctx, props);
        return map;
    };
    if (!leftCasts.Keys().Empty()) {
        join.SetLeftInput(makeMap(join.GetLeftInput(), std::move(leftCasts)));
    }
    if (!rightCasts.Keys().Empty()) {
        join.SetRightInput(makeMap(join.GetRightInput(), std::move(rightCasts)));
    }
    RebindShuffleKeys(join, keys);
    join.JoinKeys = TJoinIUs(std::move(keys));
    return true;
}

bool AssignStage(IOperator* input, TRBOContext& ctx, TPlanProps& props) {
    YQL_CLOG(TRACE, CoreDq) << "Assign stages: " << input->ToString(ctx.ExprCtx, props.InfoUnitRegistry);

    if (input->Props.StageId.has_value()) {
        YQL_CLOG(TRACE, CoreDq) << "Assign stages: " << input->ToString(ctx.ExprCtx, props.InfoUnitRegistry) << " stage assigned already";
        return false;
    }

    for (const auto& child : input->GetChildren()) {
        Y_ENSURE(child->Props.StageId, "Stage assignment requires postorder traversal");
    }
    bool rewritten = false;

    if (input->Kind == EOperator::EmptySource || input->Kind == EOperator::Source) {
        TString readName;
        if (input->Kind == EOperator::Source) {
            const auto opRead = CastOperator<TOpRead>(input);
            const auto& newStage = props.StageGraph.AddSourceStage(opRead->StorageType);
            input->Props.StageId = newStage.Id();
            readName = opRead->Alias;
        } else {
            const auto& newStage = props.StageGraph.AddStage();
            input->Props.StageId = newStage.Id();
        }
        YQL_CLOG(TRACE, CoreDq) << "Assign stages source: " << readName;
    } else if (input->Kind == EOperator::Replicate) {
        auto& hub = CastOperator<TOpReplicate>(*input).GetReplicate();
        auto& producer = *hub.GetInput();
        // Match the compiler's AllowWithSpilling setting for multi-output stages.
        const auto& kqpCtx = ctx.KqpCtx;
        Y_ENSURE(kqpCtx.Config->GetEnableQueryServiceSpilling()
            && (kqpCtx.IsGenericQuery() || kqpCtx.IsScanQuery()) && kqpCtx.Config->SpillingEnabled(),
            "Cannot execute shared " << producer.GetExplainName() << " with channel spilling disabled");
        input->Props.StageId = producer.Props.StageId;
        // A Replicate over a port needs a row stream, not its producer's variant.
        if (producer.Kind == EOperator::Replicate) {
            const auto& stage = props.StageGraph.AddStage();
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(producer), stage, MakePortConnection(producer, OutputIndex(producer, props.StageGraph))));
            input->Props.StageId = stage.Id();
        }
        for (auto* port : hub.GetOutputs()) {
            port->Props.StageId = input->Props.StageId;
            port->Props.StageInputEdges = input->Props.StageInputEdges;
        }
    } else if (input->Kind == EOperator::Join) {
        const auto join = CastOperator<TOpJoin>(input);
        FinalizeJoinPhysicalProps(*join, ctx);
        if (join->Props.JoinAlgo != EJoinAlgoType::MapJoin) {
            rewritten = MaterializeJoinKeyCasts(*join, ctx, props);
        }
        if (rewritten) {
            // The connections below immediately consume the converted keys'
            // shuffle decision. Later assignments use normal property recomputation.
            join->Props.OutputIUs.reset();
            join->ComputeMetadata(ctx, props);
        }
        const auto leftOutput = OutputIndex(*join->GetLeftInput(), props.StageGraph);
        const auto rightOutput = OutputIndex(*join->GetRightInput(), props.StageGraph);

        const auto& newStage = props.StageGraph.AddStage();
        join->Props.StageId = newStage.Id();

        // For cross-join or map join we build a stage with map and broadcast connections
        // FIXME: We assume that right side is small one, map join also can work with hash shuffle connections.
        if (join->JoinKind == "Cross" || join->Props.JoinAlgo == EJoinAlgoType::MapJoin) {
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*join->GetLeftInput()), newStage, MakeIntrusive<TMapConnection>(leftOutput)));
            props.BindStageInput(*input, 1, props.StageGraph.Connect(props.GetStage(*join->GetRightInput()), newStage, MakeIntrusive<TBroadcastConnection>(rightOutput)));
        } else {
            // GraceJoin aligns its inputs. Allow spilling to avoid deadlocks
            // when two tasks are waiting for different inputs.
            auto connect = [&](ui32 index, const IOperator& producer, ui32 output) {
                auto keys = join->GetInputShuffle(index);
                TIntrusivePtr<TConnection> connection;
                if (keys.Items().empty()) {
                    connection = MakeIntrusive<TMapConnection>(output);
                } else {
                    connection = MakeIntrusive<TShuffleConnection>(std::move(keys), output, /*useSpilling=*/true);
                }
                props.BindStageInput(*input, index, props.StageGraph.Connect(props.GetStage(producer), newStage, std::move(connection)));
            };
            connect(0, *join->GetLeftInput(), leftOutput);
            connect(1, *join->GetRightInput(), rightOutput);
        }
        YQL_CLOG(TRACE, CoreDq) << "Assign stages join";
    } else if (input->Kind == EOperator::Filter || input->Kind == EOperator::Map) {
        auto childOp = CastOperator<IUnaryOperator>(input)->GetInput().Get();
        const auto prevStageId = *(childOp->Props.StageId);

        if (childOp->Kind == EOperator::Replicate) {
            auto& newStage = props.StageGraph.AddStage();
            input->Props.StageId = newStage.Id();
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*childOp), newStage, MakePortConnection(*childOp, OutputIndex(*childOp, props.StageGraph))));
        } else {
            // As in the old optimizer, a filter or a map runs in the stage of its input, the stage of a read included.
            input->Props.StageId = prevStageId;
        }
        YQL_CLOG(TRACE, CoreDq) << "Assign stages map/filter";
    } else if (input->Kind == EOperator::Sort) {
        auto sort = CastOperator<TOpSort>(input);
        const auto& newStage = props.StageGraph.AddStage();
        input->Props.StageId = newStage.Id();
        props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*sort->GetInput()), newStage, MakeIntrusive<TUnionAllConnection>(OutputIndex(*sort->GetInput(), props.StageGraph))));
        YQL_CLOG(TRACE, CoreDq) << "Assign stages sort";
    } else if (input->Kind == EOperator::Limit) {
        const auto limit = CastOperator<TOpLimit>(input);
        const auto limitInput = limit->GetInput().Get();
        const auto prevStageId = *limitInput->Props.StageId;
        if (limitInput->GetKind() == EOperator::Sort) {
            // Put limit to sort stage.
            limit->Props.StageId = prevStageId;
        } else {
            const auto& newStage = props.StageGraph.AddStage();
            const auto output = OutputIndex(*limitInput, props.StageGraph);
            input->Props.StageId = newStage.Id();
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*input->GetChild(0)), newStage, MakeIntrusive<TUnionAllConnection>(output)));
        }
        YQL_CLOG(TRACE, CoreDq) << "Assign stages limit";
    } else if (input->Kind == EOperator::UnionAll) {
        auto unionAll = CastOperator<TOpUnionAll>(input);

        const auto& newStage = props.StageGraph.AddStage();
        unionAll->Props.StageId = newStage.Id();
        const bool parallelUnionAllConnections = ctx.KqpCtx.Config->GetEnableParallelUnionAllConnectionsForExtend();

        // Connect the inputs in child order: the physical conversion pairs stage arguments
        // with the connections of this stage.
        ui32 childIndex = 0;
        for (const auto& child : unionAll->GetChildren()) {
            props.BindStageInput(*input, childIndex++, props.StageGraph.Connect(props.GetStage(*child), newStage, MakeIntrusive<TUnionAllConnection>(OutputIndex(*child, props.StageGraph), parallelUnionAllConnections)));
        }

        YQL_CLOG(TRACE, CoreDq) << "Assign stages union_all";
    } else if (input->Kind == EOperator::Aggregate) {
        auto aggregate = CastOperator<TOpAggregate>(input);
        const auto output = OutputIndex(*aggregate->GetInput(), props.StageGraph);

        const auto& newStage = props.StageGraph.AddStage();
        aggregate->Props.StageId = newStage.Id();
        if (CanEliminateAggregateShuffle(*aggregate, ctx)) {
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*input->GetChild(0)), newStage, MakeIntrusive<TMapConnection>(output)));
        } else if (!aggregate->GetKeyColumns().Items().empty()) {
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*input->GetChild(0)), newStage, MakeIntrusive<TShuffleConnection>(GetAggregateInputShuffle(*aggregate), output)));
        } else {
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*input->GetChild(0)), newStage, MakeIntrusive<TUnionAllConnection>(output)));
        }

        YQL_CLOG(TRACE, CoreDq) << "Assign stage to aggregation ";
    } else if (input->Kind == EOperator::Window) {
        auto window = CastOperator<TOpWindow>(input);
        const auto output = OutputIndex(*window->GetInput(), props.StageGraph);

        const auto& newStage = props.StageGraph.AddStage();
        window->Props.StageId = newStage.Id();
        if (!window->GetPartitionKeys().Items().empty()) {
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*input->GetChild(0)), newStage, MakeIntrusive<TShuffleConnection>(window->GetPartitionKeys(), output)));
        } else {
            // Without partition by we assume the whole input is one partition, so do it in one task.
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*input->GetChild(0)), newStage, MakeIntrusive<TUnionAllConnection>(output)));
        }

        YQL_CLOG(TRACE, CoreDq) << "Assign stage to window";
    } else if (input->Kind == EOperator::TableLookup) {
        auto lookup = CastOperator<TOpTableLookup>(input);
        auto& exprCtx = ctx.ExprCtx;

        const auto output = OutputIndex(*lookup->GetInput(), props.StageGraph);
        const auto& newStage = props.StageGraph.AddStage();
        input->Props.StageId = newStage.Id();

        TVector<NYql::NNodes::TCoAtom> columnAtoms;
        THashSet<TString> fetchedNames;
        for (const auto id : lookup->GetColumns()) {
            const auto column = props.InfoUnitRegistry.Get(id).GetColumnName();
            if (fetchedNames.insert(column).second) {
                columnAtoms.push_back(NYql::NNodes::Build<NYql::NNodes::TCoAtom>(exprCtx, lookup->Pos).Value(column).Done());
            }
        }
        auto columnsNode = NYql::NNodes::Build<NYql::NNodes::TCoAtomList>(exprCtx, lookup->Pos).Add(columnAtoms).Done().Ptr();

        TKqpStreamLookupSettings settings;
        NYql::TExprNode::TPtr inputTypeNode;
        if (lookup->IsJoin()) {
            settings.Strategy = lookup->JoinKind == "LeftSemi" ? EStreamLookupStrategyType::LookupSemiJoinRows : EStreamLookupStrategyType::LookupJoinRows;
            // For point prefix lookup we allow null keys with it size.
            const size_t prefixSize = lookup->Prefix ? lookup->Prefix->Columns.size() : 0;
            settings.AllowNullKeysPrefixSize = prefixSize + (lookup->AllowNullKeys ? lookup->LookupKeys.Items().size() : 0);
        } else {
            settings.Strategy = EStreamLookupStrategyType::LookupRows;

            TVector<const NYql::TItemExprType*> keyItems;
            for (const auto& [key, column] : lookup->LookupKeys.Items()) {
                const auto* keyType = lookup->GetInput()->GetIUType(key, exprCtx);
                Y_ENSURE(keyType, "Lookup key type is not available");
                keyItems.push_back(exprCtx.MakeType<NYql::TItemExprType>(column, keyType));
            }
            const auto* keyStructType = exprCtx.MakeType<NYql::TStructExprType>(keyItems);
            const auto* keyListType = exprCtx.MakeType<NYql::TListExprType>(keyStructType);
            inputTypeNode = NYql::ExpandType(lookup->Pos, *keyListType, exprCtx);
        }
        auto settingsNode = settings.BuildNode(exprCtx, lookup->Pos).Ptr();

        props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*input->GetChild(0)), newStage, MakeIntrusive<TStreamLookupConnection>(output, lookup->Table, columnsNode, inputTypeNode, settingsNode)));
        YQL_CLOG(TRACE, CoreDq) << "Assign stages table lookup";
    } else if (input->Kind == EOperator::IndexLookupJoin) {
        // The lookup join shares the stage of its table lookup: the joined pairs only exist inside
        // the stage that the stream lookup connection feeds.
        auto lookupJoin = CastOperator<TOpIndexLookupJoin>(input);
        auto lookup = &lookupJoin->GetTableLookup();
        input->Props.StageId = *lookup->Props.StageId;
        YQL_CLOG(TRACE, CoreDq) << "Assign stages index lookup join";
    } else if (input->Kind == EOperator::Sequencer) {
        auto& sequencer = CastOperator<TOpSequencer>(*input);
        auto& exprCtx = ctx.ExprCtx;
        const auto pos = sequencer.Pos;
        const auto output = OutputIndex(*sequencer.GetInput(), props.StageGraph);
        const auto& newStage = props.StageGraph.AddStage();
        sequencer.Props.StageId = newStage.Id();

        TVector<TExprNode::TPtr> columns;
        TVector<TExprNode::TPtr> generatedColumns;
        TVector<const TItemExprType*> inputItems;
        for (const auto& [id, name] : sequencer.GetInputColumns().Items()) {
            columns.push_back(exprCtx.NewAtom(pos, name));
            inputItems.push_back(exprCtx.MakeType<TItemExprType>(name, sequencer.GetInput()->GetIUType(id, exprCtx)));
        }
        for (const auto& [id, name] : sequencer.GetGeneratedColumns().Items()) {
            columns.push_back(exprCtx.NewAtom(pos, name));
            generatedColumns.push_back(exprCtx.NewAtom(pos, name));
        }
        props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*input->GetChild(0)), newStage, MakeIntrusive<TSequencerConnection>(output, sequencer.Table,
                exprCtx.NewList(pos, std::move(columns)), exprCtx.NewList(pos, std::move(generatedColumns)),
                ExpandType(pos, *exprCtx.MakeType<TListExprType>(exprCtx.MakeType<TStructExprType>(inputItems)), exprCtx))));
        YQL_CLOG(TRACE, CoreDq) << "Assign stages sequencer";
    } else if (input->Kind == EOperator::TableEffect) {
        auto tableEffect = CastOperator<TOpTableEffect>(input);
        // OLAP sinks use the direct-write actor, which requires priority zero.
        const auto priority = tableEffect->Props.Metadata->StorageType == EStorageType::ColumnStorage ? 0 : props.EffectPriority;
        const auto& newStage = props.StageGraph.AddSinkStage(tableEffect->BuildSettings(ctx, props, priority));
        const auto output = OutputIndex(*tableEffect->GetInput(), props.StageGraph);
        input->Props.StageId = newStage.Id();
        props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*input->GetChild(0)), newStage, MakeIntrusive<TUnionAllConnection>(output)));
        YQL_CLOG(TRACE, CoreDq) << "Assign stages table effects";
    }
    else {
        Y_ENSURE(false, TStringBuilder() << "Unknown operator encountered: " << input->GetExplainName());
    }
    return rewritten;
}

} // anonymous namespace

void TAssignStagesStage::RunStage(TOpRoot& root, TRBOContext& ctx) {
    bool recomputeProps = false;
    for (const auto& item : root) {
        if (recomputeProps) {
            ComputeRequiredProps(root, Props, ctx, StageName);
        }
        recomputeProps = AssignStage(item.Current, ctx, root.PlanProps);
    }
    Y_ENSURE(root.PlanProps.StageGraph.IsConnected(), "Stage graph must be connected");
    Y_DEBUG_ABORT_UNLESS(!root.PlanProps.StageGraph.ContainsCycles(), "Stage graph must be acyclic");
}

} // namespace NKikimr::NKqp
