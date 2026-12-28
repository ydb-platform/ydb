#include "yql_yt_provider_impl.h"
#include "yql_yt_table.h"
#include "yql_yt_op_settings.h"

#include <yt/yql/providers/yt/expr_nodes/yql_yt_expr_nodes.h>
#include <yt/yql/providers/yt/lib/graph_reorder/yql_graph_reorder.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_graph_transformer.h>
#include <yql/essentials/utils/log/log.h>

#include <util/generic/strbuf.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

namespace NYql {

using namespace NNodes;

namespace {

constexpr ui32 PrimaryTableIndex = 2U;
constexpr ui32 SymlinkTargetIndex = 3U;

bool IsCreateSymlinkWrite(const TYtWrite& write) {
    const auto mode = NYql::GetSetting(write.Arg(4).Ref(), EYtSettingType::Mode);
    return mode && IsCreateSymlinkMode(FromString<EYtWriteMode>(mode->Tail().Content()));
}

} // namespace

class TYtEpochTransformer : public TSyncTransformerBase {
public:
    TYtEpochTransformer(TYtState::TPtr state)
        : State_(state)
    {
    }

    void Rewind() final {
        State_->NextEpochId = 1;
    }

    TStatus DoTransform(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) final {
        output = input;
        if (ctx.Step.IsDone(TExprStep::Epochs)) {
            return TStatus::Ok;
        }

        //YQL_CLOG(DEBUG, ProviderYt) << "Epoch:\n" << NCommon::ExprToPrettyString(ctx, *input);

        TNodeMap<ui32> commitEpochs;
        TStatus status = AssignCommitEpochs(input, output, ctx, commitEpochs);
        if (status.Level == TStatus::Error) {
            return status;
        }

        TNodeMap<THashSet<TString>> tableWritesBeforeCommit;
        TNodeOnNodeOwnedMap worldMap;
        status = status.Combine(AssignWriteEpochs(output, output, ctx, commitEpochs, tableWritesBeforeCommit, worldMap));
        if (status.Level == TStatus::Error) {
            return status;
        }

        status = status.Combine(AssignUseEpochs(output, output, ctx, commitEpochs, tableWritesBeforeCommit, worldMap));
        if (status.Level == TStatus::Error) {
            return status;
        }

        // Let Ytflow handle world dependencies without YT-specific reordering.
        if (State_->Types->EarlyExpandSeq && State_->Types->EngineType != EEngineType::Ytflow) {
            status = status.Combine(TYtDependencyUpdater().ReorderGraph(output, output, ctx));
        } else {
            TOptimizeExprSettings settings(nullptr);
            settings.VisitChanges = true;

            // Rename Configure! nodes
            status = status.Combine(OptimizeExpr(output, output, [&](const TExprNode::TPtr& node, TExprContext& ctx) -> TExprNode::TPtr {
                // Don't use TCoConfigure().DataSource() - result provider uses DataSink here
                if (TCoConfigure::Match(node.Get()) && node->Child(TCoConfigure::idx_DataSource)->Child(0)->Content() == YtProviderName) {
                    return ctx.RenameNode(*node, TYtConfigure::CallableName());
                }
                return node;
            }, ctx, settings));

        }

        return status;
    }

private:
    class TYtDependencyUpdater: public TDependencyUpdater {
    public:
        TYtDependencyUpdater()
            : TDependencyUpdater(YtProviderName, TYtConfigure::CallableName())
        {
        }

        TMaybe<ui32> GetReadEpoch(const TExprNode::TPtr& readNode) const final {
            TYtRead read(readNode);
            TMaybe<ui32> maxEpoch;
            if (auto list = read.Arg(2).Maybe<TExprList>()) {
                for (auto item: list.Cast()) {
                    TMaybeNode<TYtTable> table = item.Maybe<TYtPath>().Table().Maybe<TYtTable>();
                    if (!table) {
                        table = item.Maybe<TYtTable>();
                    }
                    if (table) {
                        maxEpoch = Max(maxEpoch.GetOrElse(0), TEpochInfo::Parse(table.Cast().Epoch().Ref()).GetOrElse(0));
                    }
                }
            }
            return maxEpoch;
        }

        TString GetWriteTarget(const TExprNode::TPtr& node) const final {
            TYtWrite write(node);
            return TStringBuilder() << "yt;" << write.DataSink().Cluster().Value() << ';' << TYtTableInfo(write.Arg(2)).Name;
        }
    };

    TStatus AssignCommitEpochs(const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx,
        TNodeMap<ui32>& commitEpochs)
    {
        TOptimizeExprSettings settings(nullptr);
        settings.VisitChanges = true;
        auto status = OptimizeExpr(input, output, [&](const TExprNode::TPtr& node, TExprContext& ctx) -> TExprNode::TPtr {
            // Assign uniq epoch for each commit
            if (auto maybeCommit = TMaybeNode<TCoCommit>(node)) {
                auto commit = maybeCommit.Cast();

                if (!commit.DataSink().Maybe<TYtDSink>()) {
                    return node;
                }

                auto settings = NCommon::ParseCommitSettings(commit, ctx);
                if (settings.Epoch) {
                    commitEpochs[node.Get()] = FromString<ui32>(settings.Epoch.Cast().Value());
                } else {
                    const ui32 commitEpoch = State_->NextEpochId++;
                    settings.Epoch = Build<TCoAtom>(ctx, commit.Pos())
                        .Value(ToString(commitEpoch))
                        .Done();
                    if (node->ChildrenSize() > TCoCommit::idx_Settings) {
                        node->ChildRef(TCoCommit::idx_Settings) = settings.BuildNode(ctx).Ptr();
                    } else {
                        auto children = node->ChildrenList();
                        children.push_back(settings.BuildNode(ctx).Ptr());
                        node->ChangeChildrenInplace(std::move(children));
                    }
                    commitEpochs[node.Get()] = commitEpoch;
                }
            }
            return node;
        }, ctx, settings);

        if (input != output) {
            YQL_CLOG(INFO, ProviderYt) << "Epoch-AssignCommitEpochs";
        }

        return status;
    }

    TVector<TYtWrite> FindWritesBeforeCommit(const TCoCommit& commit, TNodeOnNodeOwnedMap& worldMap) const {
        auto cluster = commit.DataSink().Cast<TYtDSink>().Cluster().Value();

        TVector<TYtWrite> writes;
        VisitExprByFirst(commit.Ptr(), [&](const TExprNode::TPtr& node) {
            if (auto maybeWrite = TMaybeNode<TYtWrite>(node)) {
                if (auto ds = maybeWrite.DataSink()) { // Validate provider
                    if (ds.Cast().Cluster().Value() == cluster) {
                        writes.push_back(maybeWrite.Cast());
                    }
                }
            } else if (auto ds = TMaybeNode<TCoCommit>(node).DataSink().Maybe<TYtDSink>()) {
                if (ds.Cast().Cluster().Value() == cluster && commit.Ptr().Get() != node.Get()) {
                    return false; // Stop traversing
                }
            }
            return true;
        }, worldMap);

        return writes;
    }

    TStatus AssignWriteEpochs(const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx,
        const TNodeMap<ui32>& commitEpochs, TNodeMap<THashSet<TString>>& tableWritesBeforeCommit,
        TNodeOnNodeOwnedMap& worldMap)
    {
        if (commitEpochs.empty()) {
            return TStatus::Ok;
        }

        TExprNode::TListType commits;
        VisitExprByFirst(input, [&](const TExprNode::TPtr& node) {
            if (auto ds = TMaybeNode<TCoCommit>(node).DataSink().Maybe<TYtDSink>()) {
                commits.push_back(node);
            }
            return true;
        }, worldMap);

        TNodeMap<ui32> writeCommitEpochs;
        // Find all writes before commits
        for (auto& commitNode: commits) {
            auto commit = TCoCommit(commitNode);
            auto it = commitEpochs.find(commitNode.Get());
            YQL_ENSURE(it != commitEpochs.end());
            const ui32 commitEpoch = it->second;

            TVector<TYtWrite> writes = FindWritesBeforeCommit(commit, worldMap);
            THashMap<TString, TVector<TExprNode::TPtr>> writesByTable;
            THashSet<TString> tableNames;
            for (auto write: writes) {
                TYtTableInfo tableInfo(write.Arg(2));
                if (!tableInfo.CommitEpoch.Defined()) {
                    writeCommitEpochs[write.Raw()] = commitEpoch;
                } else if (*tableInfo.CommitEpoch != commitEpoch) {
                    ctx.AddError(TIssue(ctx.GetPosition(write.Pos()), TStringBuilder()
                        << "Table " << tableInfo.Name.Quote() << " write belongs to multiple commits with different epochs"));
                    return TStatus::Error;
                }
                tableNames.insert(tableInfo.Name);

                // Graph is traversed from the end, so store the last write for each table, which is
                // actually executed first
                writesByTable[tableInfo.Name].push_back(write.Ptr());
            }
            for (auto& w: writesByTable) {
                if (auto cnt = std::count_if(w.second.begin(), w.second.end(), [](const auto& p) { return NYql::HasSetting(*p->Child(4), EYtSettingType::Initial); })) {
                    YQL_ENSURE(cnt == 1, "Multiple 'initial' writes to the same table " << w.first);
                    continue;
                }
                if (w.second.size() > 1) {
                    std::stable_sort(w.second.begin(), w.second.end(), [](const auto& p1, const auto& p2) { return p1->UniqueId() < p2->UniqueId(); });
                }
                w.second.front()->ChildRef(4) = NYql::AddSetting(*w.second.front()->Child(4), EYtSettingType::Initial, {}, ctx);
            }
            if (!tableNames.empty()) {
                tableWritesBeforeCommit.emplace(commitNode.Get(), std::move(tableNames));
            }
        }

        if (writeCommitEpochs.empty()) {
            return TStatus::Ok;
        }

        TOptimizeExprSettings settings(nullptr);
        settings.VisitChanges = true;
        auto status = OptimizeExpr(input, output, [&](const TExprNode::TPtr& node, TExprContext& ctx) -> TExprNode::TPtr {
            if (node->IsCallable(TYtWrite::CallableName())) {
                const auto it = writeCommitEpochs.find(node.Get());
                if (writeCommitEpochs.cend() != it) {
                    TYtTableInfo tableInfo = node->ChildPtr(2);
                    tableInfo.CommitEpoch = it->second;
                    node->ChildRef(2) = tableInfo.ToExprNode(ctx, node->Pos()).Ptr();
                }
            }
            return node;
        }, ctx, settings);

        YQL_CLOG(INFO, ProviderYt) << "Epoch-AssignWriteEpochs";
        return status;
    }

    TVector<const TExprNode*> FindCommitsBeforeNode(const TExprNode& startNode, TStringBuf cluster,
        const TNodeMap<THashSet<TString>>& tableWritesBeforeCommit, TNodeOnNodeOwnedMap& worldMap)
    {
        TVector<const TExprNode*> commits;
        VisitExprByFirst(startNode, [&](const TExprNode& node) {
            if (auto ds = TMaybeNode<TCoCommit>(&node).DataSink().Maybe<TYtDSink>()) {
                if (tableWritesBeforeCommit.find(&node) != tableWritesBeforeCommit.end() && ds.Cast().Cluster().Value() == cluster) {
                    commits.push_back(&node);
                }
            }
            return true;
        }, worldMap);
        return commits;
    }

    TStatus AssignUseEpochs(const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx,
        const TNodeMap<ui32>& commitEpochs, const TNodeMap<THashSet<TString>>& tableWritesBeforeCommit,
        TNodeOnNodeOwnedMap& worldMap)
    {
        TNodeMap<TNodeMap<ui32>> ioEpochs;
        VisitExpr(input, [&](const TExprNode::TPtr& node) {
            if (auto ds = TMaybeNode<TYtRead>(node).DataSource()) {
                if (tableWritesBeforeCommit.empty()) {
                    return true;
                }
                auto clusterName = ds.Cast().Cluster().Value();
                auto commitDeps = FindCommitsBeforeNode(*node, clusterName, tableWritesBeforeCommit, worldMap);
                if (commitDeps.empty()) {
                    return true;
                }

                TYtRead read(node);
                if (auto list = read.Arg(2).Maybe<TExprList>()) {
                    THashMap<TString, ui32> tableEpochs;
                    for (auto item: list.Cast()) {
                        TMaybeNode<TYtTable> tableNode = item.Maybe<TYtPath>().Table().Maybe<TYtTable>();
                        if (!tableNode) {
                            tableNode = item.Maybe<TYtTable>();
                        }

                        if (tableNode) {
                            TYtTableInfo tableInfo(tableNode.Cast());
                            if (!tableInfo.Epoch.Defined()) {
                                TMaybe<ui32> epoch;
                                if (auto p = tableEpochs.FindPtr(tableInfo.Name)) {
                                    epoch = *p;
                                }
                                else {
                                    for (auto commit: commitDeps) {
                                        auto itWrites = tableWritesBeforeCommit.find(commit);
                                        if (itWrites != tableWritesBeforeCommit.end() && itWrites->second.contains(tableInfo.Name)) {
                                            auto itCommit = commitEpochs.find(commit);
                                            YQL_ENSURE(itCommit != commitEpochs.end());
                                            epoch = Max<ui32>(itCommit->second, epoch.GetOrElse(0));
                                        }
                                    }
                                }
                                tableEpochs[tableInfo.Name] = epoch.GetOrElse(0);

                                if (0 != epoch.GetOrElse(0)) {
                                    ioEpochs[node.Get()][tableNode.Raw()] = *epoch;
                                    State_->EpochDependencies[*epoch].emplace(clusterName, tableInfo.Name);
                                }
                            }
                        }
                    }
                }
            }
            else if (auto ds = TMaybeNode<TYtWrite>(node).DataSink()) {
                if (tableWritesBeforeCommit.empty()) {
                    return true;
                }
                auto clusterName = ds.Cast().Cluster().Value();
                auto commitDeps = FindCommitsBeforeNode(*node, clusterName, tableWritesBeforeCommit, worldMap);
                if (commitDeps.empty()) {
                    return true;
                }

                TYtWrite write(node);
                const auto registerTableEpoch = [&] (TExprBase table) {
                    if (!table.Maybe<TYtTable>()) {
                        return;
                    }
                    TYtTableInfo tableInfo(table);
                    if (!tableInfo.Epoch.Defined()) {
                        TMaybe<ui32> epoch;
                        for (auto commit: commitDeps) {
                            auto itWrites = tableWritesBeforeCommit.find(commit);
                            if (itWrites != tableWritesBeforeCommit.end() && itWrites->second.contains(tableInfo.Name)) {
                                auto itCommit = commitEpochs.find(commit);
                                YQL_ENSURE(itCommit != commitEpochs.end());
                                epoch = Max<ui32>(itCommit->second, epoch.GetOrElse(0));
                            }
                        }

                        if (0 != epoch.GetOrElse(0)) {
                            ioEpochs[node.Get()][table.Raw()] = *epoch;
                            State_->EpochDependencies[*epoch].emplace(clusterName, tableInfo.Name);
                        }
                    }
                };
                registerTableEpoch(write.Arg(PrimaryTableIndex));
                if (IsCreateSymlinkWrite(write)) {
                    registerTableEpoch(write.Arg(SymlinkTargetIndex));
                }
            }
            else if (auto maybeRead = TMaybeNode<TYtReadTable>(node)) {
                auto cluster = TString{maybeRead.Cast().DataSource().Cluster().Value()};
                for (auto section: maybeRead.Cast().Input()) {
                    for (auto path: section.Paths()) {
                        if (auto table = path.Table().Maybe<TYtTable>()) {
                            if (auto epoch = TEpochInfo::Parse(table.Epoch().Ref()).GetOrElse(0)) {
                                State_->EpochDependencies[epoch].emplace(cluster, table.Cast().Name().Value());
                            }
                        }
                    }
                }
            }
            else if (auto maybeOp = TMaybeNode<TYtTransientOpBase>(node)) {
                auto cluster = TString{maybeOp.Cast().DataSink().Cluster().Value()};
                for (auto section: maybeOp.Cast().Input()) {
                    for (auto path: section.Paths()) {
                        if (auto table = path.Table().Maybe<TYtTable>()) {
                            if (auto epoch = TEpochInfo::Parse(table.Epoch().Ref()).GetOrElse(0)) {
                                State_->EpochDependencies[epoch].emplace(cluster, table.Cast().Name().Value());
                            }
                        }
                    }
                }
            }
            else if (const auto maybePublish = TMaybeNode<TYtPublish>(node)) {
                const auto cluster = maybePublish.Cast().DataSink().Cluster().StringValue();
                const auto table = maybePublish.Cast().Publish();
                if (const auto epoch = TEpochInfo::Parse(table.Epoch().Ref()).GetOrElse(0)) {
                    State_->EpochDependencies[epoch].emplace(cluster, table.Name().Value());
                }
            }
            else if (const auto maybeScheme = TMaybeNode<TYtReadTableScheme>(node)) {
                const auto cluster = maybeScheme.Cast().DataSource().Cluster().StringValue();
                const auto table = maybeScheme.Cast().Table();
                if (const auto epoch = TEpochInfo::Parse(table.Epoch().Ref()).GetOrElse(0)) {
                    State_->EpochDependencies[epoch].emplace(cluster, table.Name().Value());
                }
            }
            else if (const auto maybeOpBase = TMaybeNode<TYtIsolatedOpBase>(node)) {
                const auto cluster = maybeOpBase.Cast().DataSink().Cluster().StringValue();
                const auto registerDependency = [this, &cluster] (TYtTable table) {
                    if (const auto epoch = TEpochInfo::Parse(table.Epoch().Ref()).GetOrElse(0)) {
                        State_->EpochDependencies[epoch].emplace(cluster, table.Name().Value());
                    }
                };
                registerDependency(maybeOpBase.Cast().Table());
                if (const auto maybeCreateSymlink = TMaybeNode<TYtCreateSymlink>(node)) {
                    registerDependency(maybeCreateSymlink.Cast().Target());
                }
            }
            return true;
        });

        if (ioEpochs.empty()) {
            return TStatus::Ok;
        }

        TOptimizeExprSettings settings(nullptr);
        settings.VisitChanges = true;
        auto status = OptimizeExpr(input, output, [&](const TExprNode::TPtr& node, TExprContext& ctx) -> TExprNode::TPtr {
            if (TYtRead::Match(node.Get()) || TYtWrite::Match(node.Get())) {
                const auto it = ioEpochs.find(node.Get());
                if (ioEpochs.cend() != it) {
                    auto& tableEpochs = it->second;
                    const auto updateTableEpoch = [&] (ui32 index) {
                        auto tables = node->ChildPtr(index);
                        TOptimizeExprSettings subSettings(nullptr);
                        subSettings.VisitChanges = true;
                        auto subStatus = OptimizeExpr(tables, tables, [&tableEpochs](const TExprNode::TPtr& subNode, TExprContext& ctx) -> TExprNode::TPtr {
                            if (TYtTable::Match(subNode.Get())) {
                                auto tableIt = tableEpochs.find(subNode.Get());
                                if (tableEpochs.cend() != tableIt) {
                                    TYtTableInfo tableInfo = subNode;
                                    tableInfo.Epoch = tableIt->second;
                                    return tableInfo.ToExprNode(ctx, subNode->Pos()).Ptr();
                                }
                            }
                            return subNode;
                        }, ctx, subSettings);
                        if (subStatus.Level != TStatus::Ok) {
                            return false;
                        }

                        node->ChildRef(index) = std::move(tables);
                        return true;
                    };

                    if (!updateTableEpoch(PrimaryTableIndex)) {
                        return {};
                    }

                    if (TYtWrite::Match(node.Get())) {
                        TYtWrite write(node);
                        if (IsCreateSymlinkWrite(write) && !updateTableEpoch(SymlinkTargetIndex)) {
                            return {};
                        }
                    }

                    ioEpochs.erase(it);
                }
            }

            return node;
        }, ctx, settings);

        YQL_CLOG(INFO, ProviderYt) << "Epoch-AssignUseEpochs";
        return status;
    }

private:
    TYtState::TPtr State_;
};

THolder<IGraphTransformer> CreateYtEpochTransformer(TYtState::TPtr state) {
    return THolder(new TYtEpochTransformer(state));
}

}
