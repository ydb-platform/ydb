#include "kqp_rules_include.h"

#include <ydb/core/kqp/opt/rbo/copy_logical_subtree.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <util/generic/map.h>

#include <algorithm>
#include <functional>
#include <tuple>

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
    if (read.Parents.empty() || read.OlapFilterLambda || read.Limit || read.RequireSortedRead || read.SortDir != ESortDir::None
        || read.ForcePrimary || !read.ForceIndex.empty()) {
        return std::nullopt;
    }

    // A literal range captures the bounds for either storage. Other pushed predicates
    // and computed ranges cannot be compared by the read key.
    auto range = read.GetLiteralRange();
    if ((read.RangeInfo || read.OriginalPredicate) && !range) {
        return std::nullopt;
    }

    const auto table = TKqpTable(read.GetTable());
    if (table.PathId().Value().empty() || !table.SysView().Value().empty()) {
        return std::nullopt;
    }
    const auto& desc = ctx.KqpCtx.Tables->ExistingTable(ctx.KqpCtx.Cluster, table.Path().Value());
    if (!desc.Metadata) {
        return std::nullopt;
    }
    const auto storage = read.GetTableStorageType();
    const auto kind = desc.Metadata->Kind;
    const bool rowTable = storage == NYql::EStorageType::RowStorage && kind == NYql::EKikimrTableKind::Datashard;
    const bool columnTable = storage == NYql::EStorageType::ColumnStorage && kind == NYql::EKikimrTableKind::Olap;
    if (!rowTable && !columnTable) {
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

// Inlining evaluates the expression once for the lookup and once for the join.
// A volatile predicate must run just once, before its branch is collected.
bool CanInlineProjection(const TOpRead& read, TUdfDeterminism& udfs) {
    auto current = std::cref<IOperator>(read);
    while (current.get().Parents.size() == 1) {
        const auto& parent = *current.get().Parents.front().first;
        if (!IsMapOrFilter(parent.Kind)) {
            break;
        }
        if (!CanDuplicateOperator(parent, udfs)) {
            return false;
        }
        current = parent;
    }
    return true;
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

struct TReadGroup {
    TReads Ordinary;
    TReads Materialized; // The scan itself feeds a lookup binding.
    TReads Projected;    // Maps or filters precede the binding.
};

TReadGroup ClassifyReads(const TReads& reads, const TInfoUnitRegistry& registry, bool allowChannelSpilling) {
    TReadGroup group;
    for (const auto& read : reads) {
        // Each Replicate output can bind a source column to only one ID.
        if (!HasUniqueColumns(*read, registry)) {
            continue;
        }

        auto current = std::cref<IOperator>(*read);
        bool bounded = false;
        while (current.get().Parents.size() == 1) {
            const auto& parent = *current.get().Parents.front().first;
            if (!IsMapOrFilter(parent.Kind) && !IsSortOrLimit(parent.Kind)) {
                break;
            }
            bounded |= IsSortOrLimit(parent.Kind);
            current = parent;
        }

        const auto& parents = current.get().Parents;
        if (parents.empty() || !IsMaterializedReplicateOutput(*parents.front().first)) {
            if (allowChannelSpilling) {
                group.Ordinary.push_back(read);
            }
        } else if (!bounded) {
            // A sort or limit must keep its own stage before materialization.
            auto& inputs = current.get().Kind == EOperator::Source ? group.Materialized : group.Projected;
            inputs.push_back(read);
        }
    }
    return group;
}

// GetColumns() can contain range keys retained for OriginalPredicate after source pruning.
THashSet<TString> GetFetchedColumns(const TReads& reads, const TInfoUnitRegistry& registry) {
    THashSet<TString> columns;
    for (const auto& read : reads) {
        for (const auto id : read->GetSourceColumns()) {
            columns.insert(registry.Get(id).GetColumnName());
        }
    }
    return columns;
}

bool IsCovered(const TOpRead& read, const THashSet<TString>& columns, const TInfoUnitRegistry& registry) {
    return AllOf(read.GetSourceColumns(), [&](TInfoUnitId id) {
        return columns.contains(registry.Get(id).GetColumnName());
    });
}

TReads SelectOrdinaryReads(const TReads& reads, const TInfoUnitRegistry& registry) {
    if (reads.size() < 2) {
        return {};
    }

    TReads selected;
    TReads bounded;
    for (const auto& read : reads) {
        auto& candidates = IsSortOrLimit(GetBranchConsumer(*read)) ? bounded : selected;
        candidates.push_back(read);
    }

    // Never turn several short ordered reads into a full scan.
    if (selected.empty()) {
        return {};
    }

    // Keep the named source and its outputs in place.
    const auto named = std::ranges::find_if(selected, [](const auto& read) { return HasReplicateParent(*read); });
    if (named != selected.end()) {
        std::iter_swap(selected.begin(), named);
    }
    if (!bounded.empty()) {
        const auto columns = GetFetchedColumns(selected, registry);
        for (const auto& read : bounded) {
            if (IsCovered(*read, columns, registry) && CanEvaluateExtraRows(*read)) {
                selected.push_back(read);
            }
        }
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

TIntrusivePtr<TReplicate> GetOrCreateReplicate(TOpRead& read, TInfoUnitRegistry& registry, TReplicate::EMode mode) {
    const auto [parent, index] = read.Parents.front();
    if (mode != TReplicate::EMode::CollectOutputs && HasReplicateParent(read)) {
        return TIntrusivePtr<TReplicate>(&CastOperator<TOpReplicate>(*parent).GetReplicate());
    }
    auto replicate = TReplicate::Create(parent->GetChild(index), read.Pos, registry);
    replicate->Mode = mode;
    parent->SetChild(index, replicate->AddOutput());
    return replicate;
}

void AttachRead(const TOpRead& read, TReplicate& replicate, const TColumnIds& columns, const TInfoUnitRegistry& registry) {
    // Preserve each consumer's original IDs. Liveness drops the other columns on its output.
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
            auto& replicateOutput = CastOperator<TOpReplicate>(*edge.first);
            attach(replicateOutput, replicateOutput.GetRebindings());
        }
    } else {
        attach(read, {});
    }
}

bool ShareReads(const TReads& reads, TInfoUnitRegistry& registry, TReplicate::EMode mode) {
    if (reads.size() < 2) {
        return false;
    }
    const auto columns = BuildProducerColumns(reads, registry);
    const auto replicate = GetOrCreateReplicate(*reads.front(), registry, mode);
    for (size_t i = 1; i < reads.size(); ++i) {
        AttachRead(*reads[i], *replicate, columns, registry);
    }
    return true;
}

// Only joins on the same materialized scan are compared here. Storage names
// identify their columns even though each consumer has its own IDs.
struct TProbeKey {
    TString Path;
    TString PathId;
    TString Version;
    TVector<std::pair<TString, TString>> Keys;
    TVector<TString> Columns;

    bool operator<(const TProbeKey& other) const {
        return std::tie(Path, PathId, Version, Keys, Columns)
             < std::tie(other.Path, other.PathId, other.Version, other.Keys, other.Columns);
    }
};

using TLookupJoins = TVector<TIntrusivePtr<TOpJoin>>;
using TProbeGroups = TMap<TProbeKey, TLookupJoins>;

std::optional<TProbeKey> GetShareableProbeKey(const TOpJoin& join, const TInfoUnitRegistry& registry) {
    if (join.GetRightInput()->Kind != EOperator::TableLookup || HasEqualNullsKey(join.JoinKeys)) {
        return std::nullopt;
    }

    // One equality per prefix column determines the entire probe, including casts.
    const auto& lookup = CastOperator<TOpTableLookup>(*join.GetRightInput());
    if (lookup.Strategy != ELookupStrategy::LookupRows || lookup.Prefix || lookup.FetchedRowFilter
        || lookup.LookupKeys.Items().size() != join.JoinKeys.Items().size()) {
        return std::nullopt;
    }

    const auto table = TKqpTable(lookup.Table);
    TProbeKey probe{
        .Path = table.Path().StringValue(),
        .PathId = table.PathId().StringValue(),
        .Version = table.Version().StringValue(),
    };
    for (const auto& [left, right, _] : join.JoinKeys.Items()) {
        probe.Keys.emplace_back(registry.Get(left).GetColumnName(), registry.Get(right).GetColumnName());
    }
    for (const auto id : lookup.GetColumns()) {
        probe.Columns.push_back(registry.Get(id).GetColumnName());
    }
    std::ranges::sort(probe.Columns);
    return probe;
}

void CollectLookupProbes(const TOpRead& read, TProbeGroups& probes, const TInfoUnitRegistry& registry) {
    for (const auto& [replicateOutput, _] : read.Parents) {
        if (replicateOutput->Parents.size() != 1 || !CastOperator<TOpReplicate>(*replicateOutput).IsPrimary()) {
            continue;
        }
        const auto [parent, index] = replicateOutput->Parents.front();
        if (index != 0 || parent->Kind != EOperator::Join) {
            continue;
        }
        auto& join = CastOperator<TOpJoin>(*parent);
        if (!join.GetLHSKeys().IsSubsetOf(read.GetColumns())) {
            continue;
        }
        if (auto key = GetShareableProbeKey(join, registry)) {
            probes[std::move(*key)].emplace_back(&join);
        }
    }
}

void ShareLookupProbe(const TLookupJoins& joins, TInfoUnitRegistry& registry) {
    const auto lookup = CastOperator<TOpTableLookup>(joins.front()->GetRightInput());
    TColumnIds columns;
    for (const auto id : lookup->GetColumns()) {
        if (!columns.emplace(registry.Get(id).GetColumnName(), id).second) {
            return;
        }
    }

    auto replicate = TReplicate::Create(lookup, lookup->Pos, registry);
    joins.front()->SetRightInput(replicate->AddOutput());
    for (size_t i = 1; i < joins.size(); ++i) {
        const auto& other = CastOperator<TOpTableLookup>(*joins[i]->GetRightInput());
        TSubstitutions bindings;
        for (const auto id : other.GetColumns()) {
            bindings.Add(columns.at(registry.Get(id).GetColumnName()), id);
        }
        joins[i]->SetRightInput(replicate->AddOutput(std::move(bindings)));
    }
}

// Keep the existing binding on the first output. Reuse it only if doing so
// won't store an extra filter or projection column for every input row.
TReads SelectMaterializedOutputs(TReadGroup& group, const TInfoUnitRegistry& registry, TUdfDeterminism& udfs) {
    const auto columns = GetFetchedColumns(group.Materialized, registry);
    TReads outputs{group.Materialized.front()};
    for (const auto& read : group.Projected) {
        if (IsCovered(*read, columns, registry) && CanInlineProjection(*read, udfs)) {
            group.Materialized.push_back(read);
        } else {
            outputs.push_back(read);
        }
    }
    for (const auto& read : group.Ordinary) {
        if (GetBranchConsumer(*read) == EOperator::UnionAll && IsCovered(*read, columns, registry)) {
            group.Materialized.push_back(read);
        }
    }
    return outputs;
}

bool ShareReadGroup(const TReads& reads, TInfoUnitRegistry& registry, bool allowChannelSpilling, TUdfDeterminism& udfs) {
    if (reads.size() < 2) {
        return false;
    }

    auto group = ClassifyReads(reads, registry, allowChannelSpilling);
    if (group.Materialized.empty()) {
        const auto ordinary = SelectOrdinaryReads(group.Ordinary, registry);
        const bool shared = ShareReads(ordinary, registry, TReplicate::EMode::Channels);
        const bool collected = ShareReads(group.Projected, registry, TReplicate::EMode::CollectOutputs);
        return shared || collected;
    }

    // Identify identical probes before changing the outputs of the original scans.
    TProbeGroups probes;
    if (allowChannelSpilling && group.Materialized.size() > 1) {
        for (const auto& read : group.Materialized) {
            CollectLookupProbes(*read, probes, registry);
        }
    }
    const auto outputs = SelectMaterializedOutputs(group, registry, udfs);
    const bool shared = ShareReads(group.Materialized, registry, TReplicate::EMode::MaterializeInput);
    for (const auto& [_, joins] : probes) {
        if (joins.size() > 1) {
            ShareLookupProbe(joins, registry);
        }
    }
    const bool collected = ShareReads(outputs, registry, TReplicate::EMode::CollectOutputs);
    return shared || collected;
}

} // anonymous namespace

bool TShareTableReadsStage::CanFuseWithInput(const IUnaryOperator& op, const TRBOContext& ctx, const TPlanProps& props) {
    const auto& input = *op.GetInput();
    if (op.Props.StageId == input.Props.StageId) {
        return false;
    }
    if (input.Kind != EOperator::Replicate) {
        return true;
    }
    const auto& replicateOutput = CastOperator<TOpReplicate>(input);
    if (replicateOutput.GetReplicate().Mode == TReplicate::EMode::CollectOutputs) {
        return IsMapOrFilter(op.Kind);
    }
    const auto& producer = replicateOutput.GetInput();
    if (props.WithEffects || producer->Kind != EOperator::Source || !GetShareableReadKey(CastOperator<TOpRead>(*producer), ctx)) {
        return false;
    }
    // A branch-local sort or limit is lowered inside the Switch, before the channel.
    const auto consumer = GetBranchConsumer(replicateOutput);
    if (IsSortOrLimit(consumer)) {
        return CanEvaluateExtraRows(replicateOutput);
    }
    return CanFuseWithoutRowCheck(consumer);
}

void TShareTableReadsStage::RunStage(TOpRoot& root, TRBOContext& ctx) {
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
        changed |= ShareReadGroup(reads, registry, AllowChannelSpilling, ctx.UdfDeterminism);
    }
    if (changed) {
        root.RecomputeOutputIUsSubtree();
    }
}

} // namespace NKikimr::NKqp
