#include "type_ann_yql_projection.h"
#include "type_ann_sql.h"
#include "type_ann_yql_without.h"

#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_sqlselect.h>

#include <algorithm>

namespace NYql::NTypeAnnImpl {

namespace {

TMaybe<TString> BoundStarAlias(const TExprNode& item, bool explicitMetadata) {
    if (explicitMetadata && item.ChildrenSize() == 4) {
        if (const auto star = GetSetting(*item.Child(2), "star")) {
            return star->ChildrenSize() == 2 ? TMaybe<TString>(star->Tail().Content()) : Nothing();
        }
    }
    const auto& lambda = item.Tail();
    const auto& row = lambda.Head().Head();
    if (&lambda.Tail() == &row) {
        return Nothing();
    }
    const auto& rowType = *row.GetTypeAnn()->Cast<TStructExprType>();
    TString alias;
    if (rowType.GetSize()) {
        RemoveAlias(rowType.GetItems().front()->GetName(), alias);
    }
    return alias;
}

void AddInputColumns(const TInput& input, const TUsingColumns& keys, TProjectionInputs& scope) {
    const auto add = [&](TStringBuf name, TStringBuf physicalName) {
        TString member = MakeAliasedColumn(input.Alias, physicalName);
        const auto* key = input.Priority == TInput::Current && !keys.empty() ? FindUsingColumn(keys, name, input.Alias, physicalName) : nullptr;
        const auto [it, inserted] = scope.Columns.try_emplace(member, TInputColumn{.Source = &input, .LogicalName = TString(name), .Type = input.Type->FindItemType(physicalName), .UsingGroup = key});
        if (inserted && key) {
            scope.KeyMembers[key].push_back(std::move(member));
        }
    };

    if (input.Order) {
        for (const auto& column : *input.Order) {
            add(column.LogicalName, column.PhysicalName);
        }
    } else {
        for (const auto* item : input.Type->GetItems()) {
            add(item->GetName(), item->GetName());
        }
    }
}

TProjectionInputs CollectProjectionInputs(const TInputs& inputs, const TUsingColumns& keys) {
    TProjectionInputs scope;
    for (const auto& [id, key] : keys) {
        scope.MergedKeys.emplace(key.PhysicalName, &key);
    }

    size_t currentCount = 0;
    for (const auto& input : inputs) {
        if (input.Priority == TInput::Current) {
            scope.CurrentAliases.insert(input.Alias);
            ++currentCount;
        } else if (input.Priority == TInput::External) {
            scope.ExternalAliases.insert(input.Alias);
        }

        AddInputColumns(input, keys, scope);
    }

    scope.IsJoin = currentCount > 1;
    return scope;
}

TStarProjection CollectStarProjection(const TExprNode& item, const TProjectionInputs& scope, bool explicitMetadata) {
    const auto& lambda = item.Tail();
    const auto& row = lambda.Head().Head();
    const auto& rowType = *row.GetTypeAnn()->Cast<TStructExprType>();

    TStarProjection star;
    star.SourceAlias = BoundStarAlias(item, explicitMetadata);

    const auto resolve = [&](TStringBuf member, TMaybe<TStringBuf>) -> TString {
        if (!star.SourceAlias && !rowType.FindItem(member)) {
            if (const auto* input = scope.Columns.FindPtr(member); input && input->UsingGroup) {
                return input->UsingGroup->PhysicalName;
            }
        }

        return TString(member);
    };

    const bool correlated = !scope.ExternalAliases.empty();
    const TStringBuf prefix = !correlated && star.SourceAlias ? TStringBuf(*star.SourceAlias) : TStringBuf();
    for (const auto& field : GetSqlStarItems(*lambda.GetTypeAnn()->Cast<TStructExprType>(), item.Head(), resolve)) {
        const auto physical = field.Field->GetName();
        auto member = MakeAliasedColumn(prefix, physical);
        const auto* input = scope.Columns.FindPtr(member);
        TString name = field.HasExplicitOutputName ? TString(*field.OutputName) : field.SourceName;
        if (correlated && !field.HasExplicitOutputName && input) {
            name = input->LogicalName;
        }

        const auto* key = scope.MergedKeys.Value(physical, nullptr);
        if (star.SourceAlias) {
            key = input ? input->UsingGroup : nullptr;
        }

        star.Expansion.push_back({std::move(name), {std::move(member)}, key});
    }

    return star;
}

// If a later source supplies an excluded name, keep that name in its first slot.
void RestoreBareStarOrder(TStarProjection& star) {
    THashMap<TStringBuf, size_t> removedPositions;
    for (size_t i = 0; i < star.Expansion.size(); ++i) {
        auto& column = star.Expansion[i];
        if (column.Coalesce.empty()) {
            removedPositions.try_emplace(column.LogicalName, i);
        } else if (const auto position = removedPositions.find(column.LogicalName); position != removedPositions.end()) {
            star.Expansion[position->second].Coalesce.swap(column.Coalesce);
            removedPositions.erase(position);
        }
    }
}

// Selected sources have priority over unselected sources that supply a fallback.
using TQualifiedKeys = THashMap<std::pair<const TUsingColumn*, TString>, TVector<TString>>;

TQualifiedKeys CollectQualifiedKeys(const TVector<TStarProjection>& stars, const TProjectionInputs& scope, const TExcludedMembers& excluded) {
    THashSet<TStringBuf> selected;
    for (const auto& star : stars) {
        if (star.SourceAlias) {
            selected.insert(*star.SourceAlias);
        }
    }

    if (selected.size() < 2) {
        return {};
    }

    TQualifiedKeys keys;
    for (const auto& [key, members] : scope.KeyMembers) {
        for (const auto& member : members) {
            if (!excluded.contains(member)) {
                keys[{key, scope.Columns.at(member).LogicalName}].push_back(member);
            }
        }
    }

    for (auto& [key, reads] : keys) {
        std::ranges::stable_partition(reads, [&](const TString& member) {
            return selected.contains(scope.Columns.at(member).Source->Alias);
        });
    }

    return keys;
}

bool RewriteBareKey(TStarProjectionColumn& slot, const TProjectionInputs& scope, const TExcludedMembers& excluded) {
    const auto* sources = scope.KeyMembers.FindPtr(slot.UsingGroup);
    if (!sources || sources->empty()) {
        return false;
    }

    // Keep the synthetic key unless an exclusion or different input widths require individual reads.
    const auto* type = RemoveOptionalType(scope.Columns.at(sources->front()).Type);
    const bool rebind = AnyOf(*sources, [&](const auto& member) {
        return excluded.contains(member) || (!slot.UsingGroup->Type && RemoveOptionalType(scope.Columns.at(member).Type) != type);
    });

    if (rebind) {
        slot.Coalesce.clear();
        for (const auto& member : *sources) {
            if (!excluded.contains(member)) {
                slot.Coalesce.push_back(member);
            }
        }
    }

    return rebind;
}

bool RewriteStarColumn(TStarProjectionColumn& slot, bool qualified, const TProjectionInputs& scope,
                       const TQualifiedKeys& keys, const TExcludedMembers& excluded) {
    if (!qualified && slot.UsingGroup) {
        return RewriteBareKey(slot, scope, excluded);
    }

    const auto& member = slot.Coalesce.front();
    if (excluded.contains(member)) {
        slot.Coalesce.clear();
        return true;
    }

    if (qualified && slot.UsingGroup && !keys.empty()) {
        const auto* reads = keys.FindPtr(std::pair{slot.UsingGroup, scope.Columns.at(member).LogicalName});
        if (reads && reads->size() > 1) {
            // Only the first selected source emits this shared key.
            slot.Coalesce = reads->front() == member ? *reads : TVector<TString>{};
            return true;
        }
    }

    return false;
}

bool RewriteStarColumns(TVector<TStarProjection>& stars, const TProjectionInputs& scope, const TExcludedMembers& excluded, bool mergeQualified) {
    const auto keys = mergeQualified ? CollectQualifiedKeys(stars, scope, excluded) : TQualifiedKeys{};
    bool changed = false;

    for (auto& star : stars) {
        for (auto& column : star.Expansion) {
            changed |= RewriteStarColumn(column, star.SourceAlias.Defined(), scope, keys, excluded);
        }

        if (!star.SourceAlias) {
            RestoreBareStarOrder(star);
        }
    }

    return changed;
}

void BuildStarValue(TExprNodeBuilder& lambda, const TVector<TString>& members) {
    if (members.size() == 1) {
        lambda.Callable("Member").Arg(0, "row").Atom(1, members.front()).Seal();
        return;
    }

    auto coalesce = lambda.Callable("Coalesce");
    for (ui32 i = 0; i < members.size(); ++i) {
        coalesce.Callable(i, "Member").Arg(0, "row").Atom(1, members[i]).Seal();
    }

    coalesce.Seal();
}

TExprNode::TPtr MakeStarResultItem(const TStarProjectionColumn& column, const TStructExprType& rowType,
                                   const TProjectionInputs& scope, TPositionHandle pos, TExprContext& ctx) {
    TVector<const TItemExprType*> types;
    for (const auto& member : column.Coalesce) {
        // Fallback fields can belong to another star.
        const auto* type = rowType.FindItemType(member);
        if (!type) {
            type = scope.Columns.at(member).Type;
        }

        types.push_back(ctx.MakeType<TItemExprType>(member, type));
    }

    auto builder = ctx.Builder(pos);
    auto item = builder.Callable("YqlResultItem");
    item.Atom(0, column.LogicalName).Add(1, ExpandType(pos, *ctx.MakeType<TStructExprType>(types), ctx));
    auto lambda = item.Lambda(2);
    lambda.Param("row");
    BuildStarValue(lambda, column.Coalesce);
    return lambda.Seal().Seal().Build();
}

// Preserve explicit SELECT expressions when replacing stars with scalar result items.
TExprNode::TListType ExpandStarItems(const TExprNode& result, const TVector<TStarProjection>& stars,
                                     const TProjectionInputs& scope, TExprContext& ctx) {
    TExprNode::TListType items;
    auto star = stars.begin();
    for (const auto& item : result.Children()) {
        if (item->Head().IsAtom()) {
            items.push_back(item);
            continue;
        }

        const auto* rowType = item->Tail().Head().Head().GetTypeAnn()->Cast<TStructExprType>();
        for (const auto& column : (star++)->Expansion) {
            if (!column.Coalesce.empty()) {
                items.push_back(MakeStarResultItem(column, *rowType, scope, item->Pos(), ctx));
            }
        }
    }

    return items;
}

TExprNode::TPtr BuildProjectionSettings(const TExprNode& settings, const TExprNode& result, const TVector<TStarProjection>& stars,
                                        const TProjectionInputs& scope, TExprContext& ctx) {
    auto items = ExpandStarItems(result, stars, scope, ctx);
    TExprNode::TListType names;
    for (const auto& item : items) {
        names.push_back(item->HeadPtr());
    }

    // The cached aliases refer to indices in the original result list.
    auto options = settings.ChildrenList();
    EraseIf(options, [](const auto& setting) {
        const auto name = setting->Head().Content();
        return name == "result" || name == "projection_order" ||
               name == "group_by_projection_aliases" || name == "having_projection_aliases";
    });

    const ui32 index = options.size();
    // clang-format off
    return ctx.Builder(settings.Pos())
        .List()
            .Add(std::move(options))
            .List(index)
                .Atom(0, "result")
                .List(1, result.Pos()).Add(std::move(items)).Seal()
            .Seal()
            .List(index + 1)
                .Atom(0, "projection_order")
                .List(1).Add(std::move(names)).Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

struct TStarInfo {
    size_t Count = 0;
    bool HasBareStar = false;
    bool HasSynthetic = false;
};

// Read aliases before binding, when even an empty qualified star still carries its source name.
TMaybe<TStarInfo> InspectStarItems(const TExprNode& result, bool allowDuplicates, bool explicitMetadata, TExprContext& ctx) {
    THashSet<TStringBuf> aliases;
    bool unbound = false;
    TStarInfo info;
    for (const auto& item : result.Children()) {
        info.HasSynthetic |= IsYqlSyntheticResultItem(*item);
        const auto& lambda = item->Tail();
        if (item->Child(1)->IsCallable("Void")) {
            unbound = true;
            const auto& body = lambda.Tail();
            if (body.IsCallable("YqlQualifiedStar") && !allowDuplicates && !aliases.insert(body.Head().Content()).second) {
                ctx.AddError(TIssue(ctx.GetPosition(body.Pos()),
                                    TStringBuilder() << "Unable to use twice same qualified asterisk. Invalid source: " << body.Head().Content()));
                return Nothing();
            }
        } else if (item->Head().IsList()) {
            ++info.Count;
            info.HasBareStar |= !BoundStarAlias(*item, explicitMetadata);
        }
    }

    return unbound ? TStarInfo{} : info;
}

} // namespace

bool IsYqlSyntheticResultItem(const TExprNode& item) {
    return item.ChildrenSize() > 3 && HasSetting(*item.Child(2), "synthetic");
}

TExprNode::TPtr AssignYqlSyntheticNames(const TExprNode& result, THashSet<TString> used, TExprContext& ctx) {
    TVector<ui32> unnamed;
    for (ui32 i = 0; i < result.ChildrenSize(); ++i) {
        const auto& item = *result.Child(i);
        if (IsYqlSyntheticResultItem(item)) {
            unnamed.push_back(i);
        } else if (item.Head().IsAtom()) {
            used.emplace(item.Head().Content());
        }
    }

    TExprNode::TListType renamed;
    for (const auto i : unnamed) {
        const auto& item = *result.Child(i);
        const auto name = AllocateSqlColumnName(i, used);
        if (item.Head().Content() != name) {
            if (renamed.empty()) {
                renamed = result.ChildrenList();
            }
            renamed[i] = ctx.ChangeChild(item, 0, ctx.NewAtom(item.Head().Pos(), name));
        }
    }
    return renamed.empty() ? nullptr : ctx.ChangeChildren(result, std::move(renamed));
}

TMaybe<TExprNode::TPtr> RewriteYqlProjection(
    const TExprNode& settings,
    const TExprNode& result,
    const TInputs& inputs,
    const TUsingColumns& usingColumns,
    TExprContext& ctx)
{
    const bool explicitMetadata = HasSetting(settings, "explicit_star_metadata");
    const auto info = InspectStarItems(result, HasSetting(settings, "allow_duplicate_columns"), explicitMetadata, ctx);
    if (!info) {
        return Nothing();
    }

    if (!info->Count) {
        return TExprNode::TPtr{};
    }

    const auto without = GetSetting(settings, "without");
    const bool ansiJoins = HasSetting(settings, "ansi_joins");
    const bool hasExternalInput = AnyOf(inputs, [](const TInput& input) { return input.Priority == TInput::External; });

    // ANSI JOIN keeps the source-specific keys of qualified stars.
    const bool canCoalesceQualifiedStars = info->Count > 1 && !usingColumns.empty() && !ansiJoins;
    if (!info->HasSynthetic && !without && !canCoalesceQualifiedStars && !hasExternalInput && !(info->HasBareStar && !usingColumns.empty())) {
        return TExprNode::TPtr{};
    }

    const auto projectionInputs = CollectProjectionInputs(inputs, usingColumns);
    TVector<TStarProjection> stars(Reserve(info->Count));
    for (const auto& item : result.Children()) {
        if (item->Head().IsList()) {
            stars.push_back(CollectStarProjection(*item, projectionInputs, explicitMetadata));
        }
    }

    const auto excluded = ResolveWithoutMembers(without.Get(), projectionInputs, stars, !HasSetting(settings, "case_insensitive_columns"), ctx);
    if (!excluded) {
        return Nothing();
    }

    const bool changed = RewriteStarColumns(stars, projectionInputs, *excluded, canCoalesceQualifiedStars);

    // WITHOUT and USING can change the names reserved during the initial projection scan.
    if (info->HasSynthetic) {
        THashSet<TString> starNames;
        for (const auto& star : stars) {
            for (const auto& field : star.Expansion) {
                if (!field.Coalesce.empty()) {
                    starNames.insert(field.LogicalName);
                }
            }
        }
        if (auto renamed = AssignYqlSyntheticNames(result, std::move(starNames), ctx)) {
            return BuildProjectionSettings(settings, *renamed, stars, projectionInputs, ctx);
        }
    }

    if (changed || hasExternalInput) {
        return BuildProjectionSettings(settings, result, stars, projectionInputs, ctx);
    }

    return TExprNode::TPtr{};
}

} // namespace NYql::NTypeAnnImpl
