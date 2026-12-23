#include "type_ann_yql_projection.h"
#include "type_ann_sql.h"
#include "type_ann_yql_group_by.h"
#include "type_ann_yql_without.h"

#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_sqlselect.h>

#include <algorithm>

namespace NYql::NTypeAnnImpl {

namespace {

bool CheckYqlQualifiedStar(const TExprNode& star, THashSet<TStringBuf>& seen, TExprContext& ctx) {
    if (!seen.insert(star.Head().Content()).second) {
        ctx.AddError(TIssue(ctx.GetPosition(star.Pos()),
            TStringBuilder() << "Unable to use twice same qualified asterisk. Invalid source: " << star.Head().Content()));
        return false;
    }
    return true;
}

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
        const auto [it, inserted] = scope.Columns.try_emplace(member, TInputColumn{.SourceAlias = input.Alias, .Priority = input.Priority, .LogicalName = TString(name), .Type = input.Type->FindItemType(physicalName), .UsingGroup = key});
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

bool CollectGroupedStarColumns(const TExprNode& groups, const TExprNode& result, const TInputs& inputs,
                               const TUsingColumns& usingColumns, TProjectionInputs& projectionInputs,
                               TVector<TStarProjection>& stars, TExprContext& ctx) {
    const TStringBuf singleSource = inputs.size() == 1 ? TStringBuf(inputs.front().Alias) : TStringBuf{};
    const auto grouped = CollectYqlGroupedColumns(groups, inputs, ctx);
    if (!grouped) {
        return false;
    }
    projectionInputs.IsJoin = inputs.size() > 1;
    for (const auto& input : inputs) {
        projectionInputs.CurrentAliases.insert(input.Alias);
    }
    for (const auto& [key, expr] : grouped->Columns) {
        const auto& [name, source] = key;
        const auto* usingColumn = source ? FindUsingColumn(usingColumns, name, source, name) : nullptr;
        projectionInputs.Columns.emplace(MakeAliasedColumn(source, name),
                                         TInputColumn{.SourceAlias = source, .Priority = TInput::Current, .LogicalName = name, .Type = nullptr, .UsingGroup = usingColumn, .GroupExpression = expr});
    }
    // Only grouped members may supply a shared key, in FROM order.
    for (const auto& input : inputs) {
        for (const auto& [key, expr] : grouped->Columns) {
            const auto& [name, source] = key;
            if (source != input.Alias) {
                continue;
            }
            const auto member = MakeAliasedColumn(source, name);
            if (const auto* usingColumn = projectionInputs.Columns.at(member).UsingGroup) {
                projectionInputs.KeyMembers[usingColumn].push_back(member);
            }
        }
    }
    for (const auto& item : result.Children()) {
        const auto& body = item->Tail().Tail();
        if (!body.IsCallable({"YqlStar", "YqlQualifiedStar"})) {
            continue;
        }
        auto& star = stars.emplace_back();
        if (body.IsCallable("YqlQualifiedStar")) {
            star.SourceAlias = TString(body.Head().Content());
            if (!projectionInputs.CurrentAliases.contains(*star.SourceAlias)) {
                ctx.AddError(TIssue(ctx.GetPosition(body.Pos()), TStringBuilder() << "Unknown correlation name: " << *star.SourceAlias));
                return false;
            }
            if (!grouped->HasGroupingSets) {
                ctx.AddError(TIssue(ctx.GetPosition(body.Pos()), TStringBuilder() << "Column " << *star.SourceAlias
                    << ".* must either be a key column in GROUP BY or it should be used in aggregation function"));
                return false;
            }
        }
        for (const auto& [key, expr] : grouped->Columns) {
            const auto& [name, source] = key;
            if (!star.SourceAlias || *star.SourceAlias == singleSource || *star.SourceAlias == source) {
                const auto member = MakeAliasedColumn(source, name);
                star.Expansion.push_back({name, {member}, star.SourceAlias ? projectionInputs.Columns.at(member).UsingGroup : nullptr});
            }
        }
    }
    return true;
}

void CoalesceGroupedStarKeys(TVector<TStarProjection>& stars, const TProjectionInputs& scope, const TExcludedMembers& excluded) {
    for (auto& star : stars) {
        if (star.SourceAlias) {
            continue;
        }

        THashSet<const TUsingColumn*> emitted;
        for (auto& column : star.Expansion) {
            if (column.Coalesce.empty()) {
                continue;
            }

            const auto* key = scope.Columns.at(column.Coalesce.front()).UsingGroup;
            if (!key) {
                continue;
            }

            column.Coalesce.clear();
            if (emitted.insert(key).second) {
                for (const auto& member : scope.KeyMembers.at(key)) {
                    if (!excluded.contains(member)) {
                        column.Coalesce.push_back(member);
                    }
                }
            }
        }
    }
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
            return selected.contains(scope.Columns.at(member).SourceAlias);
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

TExprNode::TPtr MakeStarResultItem(const TStarProjectionColumn& column, const TExprNode& itemNode,
                                   const TProjectionInputs& scope, TExprContext& ctx) {
    const auto pos = itemNode.Pos();
    const auto* input = scope.Columns.FindPtr(column.Coalesce.front());
    if (input && input->GroupExpression) {
        auto value = input->GroupExpression;

        if (column.Coalesce.size() > 1) {
            TExprNode::TListType values;
            for (const auto& member : column.Coalesce) {
                values.push_back(scope.Columns.at(member).GroupExpression);
            }

            value = ctx.NewCallable(pos, "Coalesce", std::move(values));
        }

        // clang-format off
        return ctx.Builder(pos)
            .Callable("YqlResultItem")
                .Atom(0, column.LogicalName)
                .Add(1, itemNode.ChildPtr(1))
                .Lambda(2)
                    .Set(std::move(value))
                .Seal()
            .Seal()
            .Build();
        // clang-format on
    }
    const auto& rowType = *itemNode.Tail().Head().Head().GetTypeAnn()->Cast<TStructExprType>();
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
        if (item->Head().IsAtom() && !item->Tail().Tail().IsCallable({"YqlStar", "YqlQualifiedStar"})) {
            items.push_back(item);
            continue;
        }

        for (const auto& column : (star++)->Expansion) {
            if (!column.Coalesce.empty()) {
                items.push_back(MakeStarResultItem(column, *item, scope, ctx));
            }
        }
    }

    return items;
}

TExprNode::TListType ReplaceStarColumns(const TExprNode::TListType& items, size_t starSize, bool caseSensitive) {
    THashMap<TString, TExprNode::TPtr> replacements;
    const auto key = [caseSensitive](const TExprNode& item) {
        return caseSensitive ? TString(item.Head().Content()) : to_lower(TString(item.Head().Content()));
    };
    for (size_t i = starSize; i < items.size(); ++i) {
        replacements.emplace(key(*items[i]), items[i]);
    }
    TExprNode::TListType result;
    THashSet<TString> replaced;
    for (size_t i = 0; i < starSize; ++i) {
        const auto name = key(*items[i]);
        const auto* replacement = replacements.FindPtr(name);
        result.push_back(replacement ? *replacement : items[i]);
        replaced.insert(name);
    }
    for (size_t i = starSize; i < items.size(); ++i) {
        if (!replaced.contains(key(*items[i]))) {
            result.push_back(items[i]);
        }
    }
    return result;
}

TExprNode::TPtr MapProjectionItem(const TExprNode& item, const TExprNode& mapping, TExprContext& ctx) {
    const auto& lambda = item.Tail();
    auto body = ctx.NewCallable(item.Pos(), "Apply", {mapping.ChildPtr(1), lambda.TailPtr()});
    return ctx.ChangeChild(item, item.ChildrenSize() - 1, ctx.NewLambda(lambda.Pos(), lambda.HeadPtr(), std::move(body)));
}

bool MapProjectionColumns(TExprNode::TListType& items, const TExprNode& mappings, bool caseSensitive, TExprContext& ctx) {
    for (const auto& mapping : mappings.Children()) {
        const auto option = [&](TStringBuf name) {
            return mapping->ChildrenSize() == 3 && AnyOf(mapping->Tail().Children(), [&](const auto& atom) { return atom->Content() == name; });
        };
        const bool sensitive = caseSensitive || option("case_sensitive");
        THashSet<TString> requested;
        for (const auto& name : mapping->Head().Children()) {
            requested.emplace(sensitive ? TString(name->Content()) : to_lower(TString(name->Content())));
        }
        auto missing = requested;
        for (auto& item : items) {
            if (option("case_sensitive") && !caseSensitive) {
                EraseNodesIf(missing, [&](const auto& requestedName) { return AsciiEqualsIgnoreCase(requestedName, item->Head().Content()); });
            }
            const auto name = sensitive ? TString(item->Head().Content()) : to_lower(TString(item->Head().Content()));
            if (requested.empty() || requested.contains(name)) {
                missing.erase(name);
                item = MapProjectionItem(*item, *mapping, ctx);
            }
        }
        if (!missing.empty()) {
            ctx.AddError(TIssue(ctx.GetPosition(mapping->Pos()), TStringBuilder() << "Unknown column: " << *missing.begin()));
            return false;
        }
    }
    return true;
}

TMaybe<TExprNode::TPtr> BuildProjectionSettings(const TExprNode& settings, const TExprNode& result, const TVector<TStarProjection>& stars,
                                                const TProjectionInputs& scope, bool grouped, TExprContext& ctx) {
    auto items = ExpandStarItems(result, stars, scope, ctx);
    if (const auto mappings = GetSetting(settings, "map_columns")) {
        if (!MapProjectionColumns(items, mappings->Tail(), !HasSetting(settings, "case_insensitive_columns"), ctx)) {
            return Nothing();
        }
    }
    if (HasSetting(settings, "replace_columns")) {
        YQL_ENSURE(stars.size() == 1);
        items = ReplaceStarColumns(items, stars.front().Expansion.size(), !HasSetting(settings, "case_insensitive_columns"));
    }
    if (const auto renames = GetSetting(settings, "rename_columns")) {
        const bool caseSensitive = !HasSetting(settings, "case_insensitive_columns");
        for (const auto& rename : renames->Tail().Children()) {
            for (auto& item : items) {
                const auto name = item->Head().Content();
                if (caseSensitive ? name == rename->Head().Content() : AsciiEqualsIgnoreCase(name, rename->Head().Content())) {
                    item = ctx.ChangeChild(*item, 0, rename->TailPtr());
                }
            }
        }
    }
    if (grouped) {
        // Unbound items acquire projection order after their group references are resolved.
        auto options = ReplaceSetting(settings, result.Pos(), "result", ctx.NewList(result.Pos(), std::move(items)), ctx);
        options = RemoveSetting(*options, "projection_order", ctx);
        return RemoveSetting(*options, "without", ctx);
    }
    TExprNode::TListType names;
    for (const auto& item : items) {
        names.push_back(item->HeadPtr());
    }

    // The cached aliases refer to indices in the original result list.
    auto options = settings.ChildrenList();
    EraseIf(options, [](const auto& setting) {
        const auto name = setting->Head().Content();
        return name == "result" || name == "projection_order" || name == "replace_columns" || name == "rename_columns" || name == "map_columns" ||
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
TMaybe<TStarInfo> InspectStarItems(const TExprNode& result, bool allowDuplicates, bool grouped, bool explicitMetadata, TExprContext& ctx) {
    THashSet<TStringBuf> aliases;
    bool unbound = false;
    TStarInfo info;
    for (const auto& item : result.Children()) {
        info.HasSynthetic |= IsYqlSyntheticResultItem(*item);
        const auto& lambda = item->Tail();
        if (item->Child(1)->IsCallable("Void")) {
            unbound = !grouped;
            const auto& body = lambda.Tail();
            info.Count += body.IsCallable({"YqlStar", "YqlQualifiedStar"});
            if (body.IsCallable("YqlQualifiedStar") && !allowDuplicates && !CheckYqlQualifiedStar(body, aliases, ctx)) {
                return Nothing();
            }
        } else if (!grouped && item->Head().IsList()) {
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
    TExprContext& ctx,
    const TExprNode* groups)
{
    const bool explicitMetadata = HasSetting(settings, "explicit_star_metadata");
    const auto info = InspectStarItems(result, HasSetting(settings, "allow_duplicate_columns"), groups != nullptr, explicitMetadata, ctx);
    if (!info) {
        return Nothing();
    }

    if (!info->Count) {
        return TExprNode::TPtr{};
    }

    const auto without = GetSetting(settings, "without");
    const bool replaceColumns = HasSetting(settings, "replace_columns");
    const bool renameColumns = HasSetting(settings, "rename_columns");
    const bool mapColumns = HasSetting(settings, "map_columns");
    const bool ansiJoins = HasSetting(settings, "ansi_joins");
    const bool hasExternalInput = AnyOf(inputs, [](const TInput& input) { return input.Priority == TInput::External; });

    // ANSI JOIN keeps the source-specific keys of qualified stars.
    const bool canCoalesceQualifiedStars = info->Count > 1 && !usingColumns.empty() && !ansiJoins;
    if (!groups && !info->HasSynthetic && !without && !replaceColumns && !renameColumns && !mapColumns && !canCoalesceQualifiedStars && !hasExternalInput && !(info->HasBareStar && !usingColumns.empty())) {
        return TExprNode::TPtr{};
    }

    TProjectionInputs projectionInputs;
    TVector<TStarProjection> stars(Reserve(info->Count));
    if (groups) {
        if (!CollectGroupedStarColumns(*groups, result, inputs, usingColumns, projectionInputs, stars, ctx)) {
            return Nothing();
        }
    } else {
        projectionInputs = CollectProjectionInputs(inputs, usingColumns);
        for (const auto& item : result.Children()) {
            if (item->Head().IsList()) {
                stars.push_back(CollectStarProjection(*item, projectionInputs, explicitMetadata));
            }
        }
    }

    const auto excluded = ResolveWithoutMembers(without.Get(), projectionInputs, stars, !HasSetting(settings, "case_insensitive_columns"), ctx);
    if (!excluded) {
        return Nothing();
    }

    const bool changed = RewriteStarColumns(stars, projectionInputs, *excluded, canCoalesceQualifiedStars);

    if (groups) {
        CoalesceGroupedStarKeys(stars, projectionInputs, *excluded);
    }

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
            return BuildProjectionSettings(settings, *renamed, stars, projectionInputs, groups != nullptr, ctx);
        }
    }

    if (groups || changed || hasExternalInput || replaceColumns || renameColumns || mapColumns) {
        return BuildProjectionSettings(settings, result, stars, projectionInputs, groups != nullptr, ctx);
    }

    return TExprNode::TPtr{};
}

} // namespace NYql::NTypeAnnImpl
