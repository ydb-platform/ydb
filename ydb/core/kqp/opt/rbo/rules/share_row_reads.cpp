#include "kqp_rules_include.h"

#include <yql/essentials/core/yql_opt_utils.h>

#include <util/generic/map.h>

#include <algorithm>
#include <functional>

namespace NKikimr::NKqp {

namespace {

struct TReadKey {
    TStringBuf Path;
    TStringBuf PathId;
    TStringBuf Version;
    TExprNode::TPtr Range;

    bool operator==(const TReadKey& other) const {
        if (Path != other.Path || PathId != other.PathId || Version != other.Version) {
            return false;
        }
        const auto* left = Range.Get();
        const auto* right = other.Range.Get();
        return left == right || (left && right && CompareExprTrees(left, right));
    }

    struct THasher {
        size_t operator()(const TReadKey& key) const {
            auto hash = THash<TStringBuf>()(key.Path);
            if (key.Range) {
                // A literal KqlKeyRange contains only key tuples of literals, nulls or parameters.
                hash = CombineHashes(hash, HashRange(*key.Range));
            }
            return hash;
        }

        static size_t HashRange(const TExprNode& node) {
            auto hash = THash<TStringBuf>()(node.Content());
            for (const auto& child : node.Children()) {
                hash = CombineHashes(hash, HashRange(*child));
            }
            return hash;
        }
    };
};

using TReads = TVector<TIntrusivePtr<TOpRead>>;
using TColumnIds = TMap<TString, TInfoUnitId>;

std::optional<TReadKey> GetShareableReadKey(const TOpRead& read, const TRBOContext& ctx) {
    if (read.GetTableStorageType() != NYql::EStorageType::RowStorage || read.Parents.empty()
        || read.OlapFilterLambda || read.Limit || read.RequireSortedRead || read.SortDir != ESortDir::None
        || read.ForcePrimary || !read.ForceIndex.empty()) {
        return std::nullopt;
    }

    // Only literal ranges can be read directly without other dependencies.
    auto range = read.GetLiteralRange();
    if ((read.RangeInfo || read.OriginalPredicate) && !range) {
        return std::nullopt;
    }

    const auto table = TKqpTable(read.GetTable());
    if (table.PathId().Value().empty() || !table.SysView().Value().empty()) {
        return std::nullopt;
    }
    const auto& desc = ctx.KqpCtx.Tables->ExistingTable(ctx.KqpCtx.Cluster, table.Path().Value());
    if (!desc.Metadata || desc.Metadata->Kind != NYql::EKikimrTableKind::Datashard) {
        return std::nullopt;
    }
    return TReadKey{table.Path().Value(), table.PathId().Value(), table.Version().Value(), std::move(range)};
}

bool IsMaterializedLookup(const IOperator& op) {
    return op.Kind == EOperator::TableLookup &&
        CastOperator<TOpTableLookup>(op).Strategy == ELookupStrategy::LookupRowsWithMaterializedKeys;
}

bool IsMapOrFilter(EOperator kind) {
    return kind == EOperator::Map || kind == EOperator::Filter;
}

bool IsSortOrLimit(std::optional<EOperator> consumer) {
    return consumer == EOperator::Sort || consumer == EOperator::Limit;
}

bool CanFuseWithoutRowCheck(std::optional<EOperator> consumer) {
    return consumer == EOperator::Join || consumer == EOperator::UnionAll || consumer == EOperator::Aggregate
        || consumer == EOperator::Window || consumer == EOperator::TableLookup;
}

// Follow the maps and filters that can run in the same stage as their input.
std::optional<EOperator> GetBranchConsumer(const IOperator& input) {
    auto current = std::cref(input);
    while (current.get().Parents.size() == 1) {
        const auto& parent = *current.get().Parents.front().first;
        if (IsMaterializedLookup(parent)) {
            return std::nullopt;
        }
        if (!IsMapOrFilter(parent.Kind)) {
            return parent.Kind;
        }
        current = parent;
    }
    return std::nullopt;
}

// An ordered read can stop before visiting rows that fail an Unwrap, Ensure or UDF.
// Sharing evaluates the maps and filters on the entire range before taking the top rows.
bool CanEvaluateExtraRows(const IOperator& input) {
    auto current = std::cref(input);
    while (current.get().Parents.size() == 1) {
        const auto& parent = *current.get().Parents.front().first;
        if (!IsMapOrFilter(parent.Kind)) {
            break;
        }
        for (const auto& expr : parent.GetExpressions()) {
            const auto& node = expr.get().Node;
            if (node->HasSideEffects() || !IsStrict(node)) {
                return false;
            }
        }
        current = parent;
    }
    return true;
}

bool HasReplicateParent(const TOpRead& read) {
    return read.Parents.front().first->Kind == EOperator::Replicate;
}

bool HasUniqueColumns(const TOpRead& read, const TInfoUnitRegistry& registry) {
    THashSet<TString> names;
    for (const auto id : read.GetColumns()) {
        if (!names.insert(registry.Get(id).GetColumnName()).second) {
            return false;
        }
    }
    return true;
}

// Only add bounded branches that need no extra columns from storage. GetColumns()
// can also contain range keys retained for OriginalPredicate after source pruning.
void AppendCoveredReads(TReads& selected, const TReads& bounded, const TInfoUnitRegistry& registry) {
    THashSet<TString> fetched;
    for (const auto& read : selected) {
        for (const auto id : read->GetSourceColumns()) {
            fetched.insert(registry.Get(id).GetColumnName());
        }
    }

    const auto alreadyFetched = [&](TInfoUnitId id) {
        return fetched.contains(registry.Get(id).GetColumnName());
    };
    for (const auto& read : bounded) {
        if (CanEvaluateExtraRows(*read) && AllOf(read->GetSourceColumns(), alreadyFetched)) {
            selected.push_back(read);
        }
    }
}

TReads SelectReadsToShare(const TReads& reads, const TInfoUnitRegistry& registry) {
    if (reads.size() < 2) {
        return {};
    }

    TReads selected;
    TReads bounded;
    for (const auto& read : reads) {
        // A port can supply only one output ID per source column.
        if (!HasUniqueColumns(*read, registry)) {
            continue;
        }
        auto& candidates = IsSortOrLimit(GetBranchConsumer(*read)) ? bounded : selected;
        candidates.push_back(read);
    }

    // Never turn several short ordered reads into a full scan.
    if (selected.empty()) {
        return {};
    }

    // Prefer a named source so its existing ports stay in place.
    const auto named = std::ranges::find_if(selected, [](const auto& read) { return HasReplicateParent(*read); });
    if (named != selected.end()) {
        std::iter_swap(selected.begin(), named);
    }
    if (!bounded.empty()) {
        AppendCoveredReads(selected, bounded, registry);
    }
    return selected;
}

TColumnIds BuildProducerColumns(const TReads& reads, TInfoUnitRegistry& registry) {
    // Keep the producer's IDs for its existing columns, including keys retained for lookup rewrites.
    TColumnIds columns;
    for (const auto& read : reads) {
        for (const auto id : read->GetColumns()) {
            columns.try_emplace(registry.Get(id).GetColumnName(), id);
        }
    }
    auto& producer = *reads.front();
    for (auto& [name, id] : columns) {
        if (!producer.GetColumns().Contains(id)) {
            id = registry.Add(TInfoUnit(producer.Alias, name));
            producer.GetColumns().Add(id);
        }
    }
    return columns;
}

TIntrusivePtr<TReplicate> GetOrCreateReplicate(TOpRead& read, TInfoUnitRegistry& registry) {
    const auto [parent, index] = read.Parents.front();
    if (HasReplicateParent(read)) {
        return TIntrusivePtr<TReplicate>(&CastOperator<TOpReplicate>(*parent).GetReplicate());
    }
    auto replicate = TReplicate::Create(parent->GetChild(index), read.Pos, registry);
    parent->SetChild(index, replicate->AddOutput());
    return replicate;
}

void AttachRead(const TOpRead& read, TReplicate& replicate, const TColumnIds& columns, const TInfoUnitRegistry& registry) {
    // Preserve each consumer's original IDs. Liveness drops the other columns on its port.
    const auto attach = [&](const IOperator& branch, const TSubstitutions& oldBindings) {
        TSubstitutions bindings;
        for (const auto id : read.GetColumns()) {
            bindings.Add(columns.at(registry.Get(id).GetColumnName()), Substitute(id, oldBindings));
        }
        const auto [parent, index] = branch.Parents.front();
        parent->SetChild(index, replicate.AddOutput(std::move(bindings)));
    };

    // Attach named references directly so they don't send the whole read over an extra channel.
    if (HasReplicateParent(read) && AllOf(read.Parents, [](const auto& edge) { return edge.first->Parents.size() == 1; })) {
        for (const auto& edge : read.Parents) {
            auto& port = CastOperator<TOpReplicate>(*edge.first);
            attach(port, port.GetRebindings());
        }
    } else {
        attach(read, {});
    }
}

void ShareReads(const TReads& reads, TInfoUnitRegistry& registry) {
    const auto columns = BuildProducerColumns(reads, registry);
    const auto replicate = GetOrCreateReplicate(*reads.front(), registry);
    for (size_t i = 1; i < reads.size(); ++i) {
        AttachRead(*reads[i], *replicate, columns, registry);
    }
}

} // anonymous namespace

bool TShareRowReadsStage::CanFuseWithInput(const IUnaryOperator& op, const TRBOContext& ctx, const TPlanProps& props) {
    const auto& input = *op.GetInput();
    if (op.Props.StageId == input.Props.StageId) {
        return false;
    }
    if (input.Kind != EOperator::Replicate) {
        return true;
    }
    const auto& port = CastOperator<TOpReplicate>(input);
    const auto& producer = port.GetInput();
    if (props.WithEffects || producer->Kind != EOperator::Source || !GetShareableReadKey(CastOperator<TOpRead>(*producer), ctx)) {
        return false;
    }
    // A branch-local sort or limit is lowered inside the Switch, before the channel.
    const auto consumer = GetBranchConsumer(port);
    if (IsSortOrLimit(consumer)) {
        return CanEvaluateExtraRows(port);
    }
    return CanFuseWithoutRowCheck(consumer);
}

void TShareRowReadsStage::RunStage(TOpRoot& root, TRBOContext& ctx) {
    if (root.PlanProps.WithEffects) {
        return;
    }

    THashMap<TReadKey, TReads, TReadKey::THasher> groups;
    for (const auto& item : root) {
        auto& op = *item.Current;
        // A materialized lookup reads its keys in a separate transaction.
        if (IsMaterializedLookup(op)) {
            return;
        }
        if (op.Kind != EOperator::Source) {
            continue;
        }
        auto& read = CastOperator<TOpRead>(op);
        if (auto key = GetShareableReadKey(read, ctx)) {
            groups[std::move(*key)].emplace_back(&read);
        }
    }

    // Only range sources can omit retained predicate columns. Compute their demand before changing any edges.
    if (AnyOf(groups, [](const auto& group) { return group.first.Range && group.second.size() > 1; })) {
        ComputePlanLiveness(root);
    }

    // Replace slots only once traversal has finished. The next stage rebuilds parents and types.
    auto& registry = root.PlanProps.InfoUnitRegistry;
    bool changed = false;
    for (const auto& [_, reads] : groups) {
        const auto selected = SelectReadsToShare(reads, registry);
        if (selected.size() > 1) {
            ShareReads(selected, registry);
            changed = true;
        }
    }
    if (changed) {
        root.RecomputeOutputIUsSubtree();
    }
}

} // namespace NKikimr::NKqp
