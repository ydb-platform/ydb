#include <ydb/core/kqp/opt/physical/kqp_opt_phy_rules.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_utils.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

#include <yql/essentials/core/yql_expr_type_annotation.h>

#include <util/generic/guid.h>

namespace NKikimr::NKqp {

namespace {

using namespace NKikimr;
using namespace NKikimr::NKqp;

void FinalizeJoinPhysicalProps(TOpJoin& join, const TRBOContext& rboCtx) {
    auto& props = join.Props;
    const auto& config = *rboCtx.KqpCtx.Config;
    props.JoinAlgo = GetPhysicalJoinAlgo(join, rboCtx);
    props.UseBlockHashJoin = CanUseBlockHashJoin(join, rboCtx);
    if (join.IsMarkJoin()) {
        // Only the block hash join has a mark, and the decorrelation builds a mark join only when it is enabled.
        Y_ENSURE(*props.UseBlockHashJoin && config.GetEnableBlockHashJoinMark(), "Mark joins are disabled or unsupported");
        // The mark of a row depends on every right row with its join keys, so a shuffle uses the join keys and
        // never the mark keys. Without join keys the right side is broadcast.
        const bool broadcast = join.JoinKeys.Items().empty() || props.JoinAlgo == EJoinAlgoType::MapJoin;
        props.JoinAlgo = broadcast ? EJoinAlgoType::MapJoin : EJoinAlgoType::GraceJoin;
        return;
    }

    if (*props.UseBlockHashJoin && join.JoinKeys.Items().empty()) {
        // Only keyless left joins need a map join here. Cross joins already broadcast.
        if (join.JoinKind == "Cross") {
            props.JoinAlgo = EJoinAlgoType::GraceJoin;
        } else if (join.JoinKind != "Full") {
            props.JoinAlgo = EJoinAlgoType::MapJoin;
        }
    }
}

TOrderedIUs<> GetMapRepartitionKeys(IOperator& input) {
    if (!input.Props.Metadata) {
        return {};
    }
    const auto& shuffle = input.Props.Metadata->ShuffledByColumns;
    if (shuffle && shuffle->Unordered().IsSubsetOf(input.GetOutputIUs())) {
        return *shuffle;
    }
    return {};
}

const IOperator& SkipMapAndFilter(const IOperator& input) {
    const IOperator* producer = &input;
    while (producer->Kind == EOperator::Map || producer->Kind == EOperator::Filter) {
        producer = producer->GetChild(0).Get();
    }
    return *producer;
}

bool IsColumnScan(const IOperator& input) {
    const auto& producer = SkipMapAndFilter(input);
    return producer.Kind == EOperator::Source && CastOperator<TOpRead>(producer).StorageType == NYql::EStorageType::ColumnStorage;
}

bool HasColumnScanLayout(const TStage& stage, const TStageGraph& graph) {
    const TStage* current = &stage;
    while (!current->IsSource()) {
        const TStage* source = nullptr;
        for (const auto* edge : graph.IncomingEdges(*current)) {
            if (const auto* map = dynamic_cast<const TMapConnection*>(&edge->Connection()); map && !map->AlignScanToExistingMap) {
                if (source || map->RepartitionKeys.Items().empty()) {
                    return false;
                }
                source = &edge->Producer();
            }
        }
        if (!source) {
            return false;
        }
        current = source;
    }
    return current->StorageType() == NYql::EStorageType::ColumnStorage;
}

TIntrusivePtr<TConnection> MakeReplicateOutputConnection(IOperator& replicateOutput, ui32 outputIndex) {
    if (IsReplicatedRead(replicateOutput)) {
        return MakeIntrusive<TUnionAllConnection>(outputIndex);
    }
    return MakeIntrusive<TMapConnection>(outputIndex, GetMapRepartitionKeys(replicateOutput));
}

ui32 OutputIndex(const IOperator& input, TStageGraph& graph) {
    if (const auto index = GetReplicateOutputIndex(input)) {
        return graph.RegisterOutput(graph.GetStage(*input.Props.StageId), *index);
    }
    return graph.AllocateOutput(graph.GetStage(*input.Props.StageId));
}

bool ReadsMaterializedRows(const TPlanProps& props, const IOperator& input) {
    const auto& edges = props.StageGraph.IncomingEdges(props.GetStage(input));
    return edges.size() == 1 && IsConnection<TMaterializeConnection>(edges.front()->Connection());
}

const TStageEdge& ConnectMaterializedRows(TPlanProps& props, const IOperator& input, const TStage& consumer) {
    // The read sharing rule only places repeatable maps and filters between bindings.
    const bool inlineProjection = ReadsMaterializedRows(props, input);
    const auto& producer = props.GetStage(input);
    const auto output = GetReplicateOutputIndex(input);
    if (output) {
        auto& cte = props.MaterializedCtes[{producer.Id(), *output}];
        if (cte.GatherStageGuid.empty()) {
            cte.GatherStageGuid = CreateGuidAsString();
        }
    }
    return props.StageGraph.Connect(producer, consumer, MakeIntrusive<TMaterializeConnection>(inlineProjection, output.value_or(0)));
}

void AssignMaterializedReplicateOutput(TOpReplicate& replicateOutput, TPlanProps& props) {
    const auto& producer = *replicateOutput.GetInput();
    if (replicateOutput.Parents.size() == 1) {
        const auto [parent, index] = replicateOutput.Parents.front();
        if (parent->Kind == EOperator::Join && index == 0) {
            // The join binds this input directly in its own stage.
            replicateOutput.Props.StageId = producer.Props.StageId;
            return;
        }
    }

    const auto& stage = props.StageGraph.AddStage();
    replicateOutput.Props.StageId = stage.Id();
    props.BindStageInput(replicateOutput, 0, ConnectMaterializedRows(props, producer, stage));
}

void AssignMaterializedLookupJoin(TOpJoin& join, TRBOContext& ctx, TPlanProps& props) {
    // A single task must see all matches to emit each unmatched left row once.
    const auto& right = *join.GetRightInput();
    if (right.Kind == EOperator::Replicate) {
        const auto& stage = props.StageGraph.AddStage();
        join.Props.StageId = stage.Id();
        auto connection = MakeIntrusive<TUnionAllConnection>(OutputIndex(right, props.StageGraph));
        props.BindStageInput(join, 1, props.StageGraph.Connect(props.GetStage(right), stage, std::move(connection)));
    } else {
        join.Props.StageId = right.Props.StageId;
    }

    FinalizeJoinPhysicalProps(join, ctx);
    const auto& replicateOutput = CastOperator<TOpReplicate>(*join.GetLeftInput());
    props.BindStageInput(join, 0, ConnectMaterializedRows(props, *replicateOutput.GetInput(), props.GetStage(join)));
}

bool IsSingleKeyRange(const TOpRead::TRangeInfo& range) {
    // A full point prefix can also describe an IN list. Require a single literal or parameterized range.
    if (!range.LiteralRange || range.KeyColumns.empty()) {
        return false;
    }
    if (range.PointPrefixLen == range.KeyColumns.size()) {
        return true;
    }

    // BETWEEN and paired inequalities can have identical bounds without a point prefix.
    // The extractor can build separate nodes for the same key value.
    const NYql::NNodes::TKqlKeyRange bounds(range.LiteralRange);
    const auto from = bounds.From();
    const auto to = bounds.To();
    return from.Maybe<NYql::NNodes::TKqlKeyInc>() && to.Maybe<NYql::NNodes::TKqlKeyInc>() &&
        from.ArgCount() == range.KeyColumns.size() && to.ArgCount() == range.KeyColumns.size() &&
        NYql::CompareExprTreeParts(from.Ref(), to.Ref(), {});
}

bool IsSingleKeyRead(const TOpRead& read, const TRBOContext& ctx) {
    if (read.GetTableStorageType() != NYql::EStorageType::RowStorage || !read.RangeInfo || !IsSingleKeyRange(*read.RangeInfo)) {
        return false;
    }
    const auto& kqpCtx = ctx.KqpCtx;
    const auto& table = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, NYql::NNodes::TKqpTable(read.GetTable()).Path().Value());
    return table.Metadata && NOpt::UseSource(kqpCtx, table);
}

bool IsScalarAggregateOverLimitedRowRead(const TOpAggregate& aggregate, const TPlanProps& props) {
    if (!aggregate.GetKeyColumns().Items().empty() || aggregate.IsDistinctAll()) {
        return false;
    }

    // COUNT(*) can project a constant between the subquery limit and the aggregate.
    auto input = aggregate.GetInput();
    while (input->Kind == EOperator::Map) {
        input = input->GetChild(0);
    }
    return input->Kind == EOperator::Limit && props.GetStage(*input->GetChild(0)).StorageType() == NYql::EStorageType::RowStorage;
}

bool CanReuseStageForLimit(const IOperator& input, const TPlanProps& props, const TRBOContext& ctx) {
    if (input.Kind == EOperator::Replicate) {
        return false;
    }
    if (input.Kind == EOperator::Sort || props.GetStage(input).IsSingleKeyRead()) {
        return true;
    }

    // A LIMIT or a scalar aggregate already gathers the row read into a single task.
    // Keep the Data Query result cap there. A grouped aggregate can have many tasks.
    if (!ctx.KqpCtx.IsDataQuery() || (input.Kind != EOperator::Limit && input.Kind != EOperator::Aggregate)) {
        return false;
    }
    const auto& edges = props.StageGraph.IncomingEdges(props.GetStage(input));
    if (edges.size() != 1 || !IsConnection<TUnionAllConnection>(edges.front()->Connection())) {
        return false;
    }
    if (edges.front()->Producer().StorageType() == NYql::EStorageType::RowStorage) {
        return true;
    }

    // The subquery limit has its own stage. The final scalar aggregate still gathers
    // its output into one task, so the result cap can stay above the aggregate there.
    return input.Kind == EOperator::Aggregate && IsScalarAggregateOverLimitedRowRead(CastOperator<TOpAggregate>(input), props);
}

void AssignStage(IOperator* input, TRBOContext& ctx, TPlanProps& props) {
    YQL_CLOG(TRACE, CoreDq) << "Assign stages: " << input->ToString(ctx.ExprCtx, props.InfoUnitRegistry);

    if (input->Props.StageId.has_value()) {
        YQL_CLOG(TRACE, CoreDq) << "Assign stages: " << input->ToString(ctx.ExprCtx, props.InfoUnitRegistry) << " stage assigned already";
        return;
    }

    for (const auto& child : input->GetChildren()) {
        Y_ENSURE(child->Props.StageId, "Stage assignment requires postorder traversal");
    }

    if (input->Kind == EOperator::EmptySource || input->Kind == EOperator::Source) {
        TString readName;
        if (input->Kind == EOperator::Source) {
            const auto opRead = CastOperator<TOpRead>(input);
            const auto& newStage = props.StageGraph.AddSourceStage(opRead->StorageType, IsSingleKeyRead(*opRead, ctx));
            input->Props.StageId = newStage.Id();
            readName = opRead->Alias;
        } else {
            const auto& newStage = props.StageGraph.AddStage();
            input->Props.StageId = newStage.Id();
        }
        YQL_CLOG(TRACE, CoreDq) << "Assign stages source: " << readName;
    } else if (input->Kind == EOperator::Replicate) {
        auto& replicateOutput = CastOperator<TOpReplicate>(*input);
        if (IsMaterializedReplicateOutput(replicateOutput)) {
            return AssignMaterializedReplicateOutput(replicateOutput, props);
        }

        auto& hub = replicateOutput.GetReplicate();
        auto& producer = *hub.GetInput();
        // Draining all outputs into results in one transaction does not require
        // spilling. Ordinary multi-output channels still require AllowWithSpilling.
        const auto& kqpCtx = ctx.KqpCtx;
        Y_ENSURE(hub.Mode == TReplicate::EMode::CollectOutputs || (kqpCtx.Config->GetEnableQueryServiceSpilling()
            && (kqpCtx.IsGenericQuery() || kqpCtx.IsScanQuery()) && kqpCtx.Config->SpillingEnabled()),
            "Cannot execute shared " << producer.GetExplainName() << " with channel spilling disabled");
        input->Props.StageId = producer.Props.StageId;
        // A Replicate over an output needs a row stream, not its producer's variant.
        if (producer.Kind == EOperator::Replicate) {
            const auto& stage = props.StageGraph.AddStage();
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(producer), stage,
                MakeReplicateOutputConnection(producer, OutputIndex(producer, props.StageGraph))));
            input->Props.StageId = stage.Id();
        }
        for (auto* output : hub.GetOutputs()) {
            output->Props.StageId = input->Props.StageId;
            output->Props.StageInputEdges = input->Props.StageInputEdges;
        }
    } else if (input->Kind == EOperator::Join) {
        const auto join = CastOperator<TOpJoin>(input);
        if (IsMaterializedReplicateOutput(*join->GetLeftInput())) {
            return AssignMaterializedLookupJoin(*join, ctx, props);
        }
        const auto leftOutput = OutputIndex(*join->GetLeftInput(), props.StageGraph);
        const auto rightOutput = OutputIndex(*join->GetRightInput(), props.StageGraph);

        const auto& newStage = props.StageGraph.AddStage();
        join->Props.StageId = newStage.Id();

        FinalizeJoinPhysicalProps(*join, ctx);

        if (join->JoinKind == "Full" && join->JoinKeys.Items().empty()) {
            // Without a partitioning key both inputs must meet in one task.
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*join->GetLeftInput()), newStage, MakeIntrusive<TUnionAllConnection>(leftOutput)));
            props.BindStageInput(*input, 1, props.StageGraph.Connect(props.GetStage(*join->GetRightInput()), newStage, MakeIntrusive<TUnionAllConnection>(rightOutput)));
        } else if (join->JoinKind == "Cross" || join->Props.JoinAlgo == EJoinAlgoType::MapJoin) {
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*join->GetLeftInput()), newStage, MakeIntrusive<TMapConnection>(leftOutput)));
            props.BindStageInput(*input, 1, props.StageGraph.Connect(props.GetStage(*join->GetRightInput()), newStage, MakeIntrusive<TBroadcastConnection>(rightOutput)));
        }
        else {
            const auto& config = *ctx.KqpCtx.Config;
            const bool allowReuse = config.GetEnableShuffleElimination();
            auto [leftKeys, rightKeys] = GetInputPartitioning(*join, allowReuse);
            Y_ENSURE(!leftKeys.Items().empty() && !rightKeys.Items().empty(), "Join partitioning must be resolved");

            const auto canReuse = [&](const IOperator& child, const TOrderedIUs<>& keys) {
                return allowReuse && child.Props.Metadata->ShuffledByColumns == keys;
            };
            bool reuseLeft = canReuse(*join->GetLeftInput(), leftKeys);
            bool reuseRight = canReuse(*join->GetRightInput(), rightKeys);
            if (reuseLeft && reuseRight && !config._KqpShuffleEliminationBothSides.Get().GetOrElse(false)) {
                // Keep CBO's mapped side. With no preference keep the left input.
                reuseRight = join->RightShuffleBy && join->RightShuffleBy->Items().empty();
                reuseLeft = !reuseRight;
            }

            // A cast in the join stage would be too late to affect the input hashes.
            // FIXME: Should a shuffle join require matching key types here, or should it
            // insert missing casts before shuffling? Revisit when we choose shuffle keys
            // and how casts affect shuffle elimination for this join and subsequent joins.
            Y_ENSURE(join->GetLeftInput()->GetTypeAnn() && join->GetRightInput()->GetTypeAnn(), "Missing shuffle join input types");
            for (const auto& key : join->JoinKeys.Items()) {
                const auto* leftType = join->GetLeftInput()->GetIUType(key.first, ctx.ExprCtx);
                const auto* rightType = join->GetRightInput()->GetIUType(key.second, ctx.ExprCtx);
                Y_ENSURE(leftType && rightType && IsSameAnnotation(RemoveOptionality(*leftType), RemoveOptionality(*rightType)),
                    "Shuffle join keys must have the same value type before stage assignment");
            }

            // Channel spilling (UseSpilling) is opt-in: without a specific need, backpressure
            // is preferred. There are two exceptions to this:
            //
            // 1. GraceJoins. Because of the way GraceJoin algorithm is implemented, it tries to
            //    align left and right inputs. This may lead to a deadlock if two separate tasks
            //    wait for two different inputs. We explicitly set UseSpilling = true for those
            //
            // 2. MultiOutput. This is handled in tasks graph.
            //
            // All other things set UseSpilling = false instead (the default in TShuffleConnection)

            bool alignLeftScan = false;
            bool alignRightScan = false;
            if (reuseLeft && reuseRight) {
                const bool leftScan = IsColumnScan(*join->GetLeftInput());
                const bool rightScan = IsColumnScan(*join->GetRightInput());
                if (leftScan != rightScan) {
                    alignLeftScan = leftScan && HasColumnScanLayout(props.GetStage(*join->GetRightInput()), props.StageGraph);
                    alignRightScan = rightScan && HasColumnScanLayout(props.GetStage(*join->GetLeftInput()), props.StageGraph);
                }
            }

            const auto connect = [&](ui32 index, ui32 output, TOrderedIUs<> keys, bool reuse, bool alignScan) {
                TIntrusivePtr<TConnection> connection;
                if (reuse) {
                    connection = MakeIntrusive<TMapConnection>(output, std::move(keys), alignScan);
                } else {
                    connection = MakeIntrusive<TShuffleConnection>(std::move(keys), output, /*useSpilling=*/true);
                }
                const auto& producer = props.GetStage(*join->GetChild(index));
                props.BindStageInput(*join, index, props.StageGraph.Connect(producer, newStage, std::move(connection)));
            };
            connect(0, leftOutput, std::move(leftKeys), reuseLeft, alignLeftScan);
            connect(1, rightOutput, std::move(rightKeys), reuseRight, alignRightScan);
        }
        YQL_CLOG(TRACE, CoreDq) << "Assign stages join";
    } else if (input->Kind == EOperator::Filter || input->Kind == EOperator::Map) {
        auto& op = CastOperator<IUnaryOperator>(*input);
        auto& child = *op.GetInput();
        if (IsMaterializedReplicateOutput(child) || TShareTableReadsStage::CanFuseWithInput(op, ctx, props)) {
            op.Props.StageId = child.Props.StageId;
        } else {
            auto& newStage = props.StageGraph.AddStage();
            op.Props.StageId = newStage.Id();
            auto connection = MakeReplicateOutputConnection(child, OutputIndex(child, props.StageGraph));
            props.BindStageInput(op, 0, props.StageGraph.Connect(props.GetStage(child), newStage, std::move(connection)));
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
        if (CanReuseStageForLimit(*limitInput, props, ctx)) {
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
        if (aggregate->GetAggregationPhase() == EOpPhase::Final && ReadsMaterializedRows(props, *aggregate->GetInput())) {
            // The complete key set is already in one task.
            aggregate->Props.StageId = aggregate->GetInput()->Props.StageId;
            return;
        }
        const auto output = OutputIndex(*aggregate->GetInput(), props.StageGraph);

        const auto& newStage = props.StageGraph.AddStage();
        aggregate->Props.StageId = newStage.Id();
        if (CanEliminateAggregateShuffle(*aggregate, ctx)) {
            props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*input->GetChild(0)), newStage,
                MakeIntrusive<TMapConnection>(output, GetMapRepartitionKeys(*aggregate->GetInput()))));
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

        TKqpStreamLookupSettings settings;
        if (lookup->IsJoin()) {
            settings.Strategy = lookup->JoinKind == "LeftSemi" ? EStreamLookupStrategyType::LookupSemiJoinRows : EStreamLookupStrategyType::LookupJoinRows;
            // For point prefix lookup we allow null keys with it size.
            const size_t prefixSize = lookup->Prefix ? lookup->Prefix->Columns.size() : 0;
            settings.AllowNullKeysPrefixSize = prefixSize + (lookup->AllowNullKeys ? lookup->LookupKeys.Items().size() : 0);
            settings.KeepRowsOrder = lookup->KeepRowsOrder;
            if (lookup->MaxRowsProcessing) {
                settings.MaxRowsProcessing = *lookup->MaxRowsProcessing;
            }
        } else {
            settings.Strategy = EStreamLookupStrategyType::LookupRows;
        }
        auto settingsNode = settings.BuildNode(exprCtx, lookup->Pos).Ptr();

        auto connection = MakeIntrusive<TStreamLookupConnection>(output, lookup->Table, settingsNode);
        connection->MaterializeKeys = lookup->Strategy == ELookupStrategy::LookupRowsWithMaterializedKeys;
        props.BindStageInput(*input, 0, props.StageGraph.Connect(props.GetStage(*lookup->GetInput()), newStage, std::move(connection)));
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

}

} // anonymous namespace

void TAssignStagesStage::RunStage(TOpRoot& root, TRBOContext& ctx) {
    for (const auto& item : root) {
        AssignStage(item.Current, ctx, root.PlanProps);
    }
    Y_ENSURE(root.PlanProps.StageGraph.IsConnected(), "Stage graph must be connected");
    Y_DEBUG_ABORT_UNLESS(!root.PlanProps.StageGraph.ContainsCycles(), "Stage graph must be acyclic");
}

} // namespace NKikimr::NKqp
