#include "type_ann_yql_without.h"
#include "type_ann_yql_projection.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>

namespace NYql::NTypeAnnImpl {

namespace {

struct TWithoutScope {
    const TProjectionInputs& Inputs;
    bool CaseSensitive;
    THashMap<std::pair<bool, TString>, TStackVec<TStringBuf, 1>> Available;
    // Nothing means that the name has multiple physical matches among selected outer stars.
    THashMap<TString, TMaybe<TStringBuf>> OuterByName;

    bool IsExternal(TStringBuf alias) const {
        return alias && Inputs.ExternalAliases.contains(alias) && !Inputs.CurrentAliases.contains(alias);
    }

    TString Normalize(TString name) const {
        return CaseSensitive ? std::move(name) : to_lower(name);
    }

    std::pair<bool, TString> Key(TStringBuf alias, TStringBuf name, bool external) const {
        auto column = Normalize(TString(name));
        return {external, (Inputs.IsJoin || external) ? MakeAliasedColumn(alias, column) : std::move(column)};
    }

    void AddOuter(TStringBuf member, const TInputColumn& input) {
        Available[Key(input.Source->Alias, input.LogicalName, /*external=*/true)].push_back(member);

        const auto [it, inserted] = OuterByName.try_emplace(Normalize(input.LogicalName), member);
        if (!inserted && it->second && *it->second != member) {
            it->second = Nothing();
        }
    }

    bool Exclude(TStringBuf alias, TStringBuf name, TExcludedMembers& excluded) const {
        if (const auto* matches = Available.FindPtr(Key(alias, name, IsExternal(alias)))) {
            if (AnyOf(*matches, [&](TStringBuf member) { return excluded.contains(member); })) {
                return false;
            }

            excluded.insert(matches->begin(), matches->end());
            return true;
        }

        const auto* outer = alias ? nullptr : OuterByName.FindPtr(Normalize(TString(name)));
        return outer && outer->Defined() && excluded.insert(**outer).second;
    }
};

// A local field can be excluded even when its source star is absent.
// An outer field must occur in a selected outer star.
TWithoutScope CollectWithoutScope(const TProjectionInputs& inputs, const TVector<TStarProjection>& stars, bool caseSensitive) {
    TWithoutScope scope{.Inputs = inputs, .CaseSensitive = caseSensitive, .Available = {}, .OuterByName = {}};
    for (const auto& [member, input] : inputs.Columns) {
        if (input.Source->Priority == TInput::Current) {
            scope.Available[scope.Key(input.Source->Alias, input.LogicalName, /*external=*/false)].push_back(member);
        }
    }

    for (const auto& star : stars) {
        if (!star.SourceAlias || !scope.IsExternal(*star.SourceAlias)) {
            continue;
        }

        for (const auto& column : star.Expansion) {
            const auto it = inputs.Columns.find(column.Coalesce.front());
            if (it != inputs.Columns.end()) {
                scope.AddOuter(it->first, it->second);
            }
        }
    }

    return scope;
}

} // namespace

TMaybe<TExcludedMembers> ResolveWithoutMembers(
    const TExprNode* without,
    const TProjectionInputs& inputs,
    const TVector<TStarProjection>& stars,
    bool caseSensitive,
    TExprContext& ctx)
{
    TExcludedMembers members;
    if (!without) {
        return members;
    }

    const auto scope = CollectWithoutScope(inputs, stars, caseSensitive);
    const bool ifExists = without->ChildrenSize() == 3;
    for (const auto& entry : without->Child(1)->Children()) {
        const auto alias = entry->Head().Content();
        const auto name = entry->Tail().Content();
        if (!scope.Exclude(alias, name, members) && !ifExists) {
            ctx.AddError(TIssue(ctx.GetPosition(entry->Pos()), TStringBuilder() << "Member not found: " << name));
            return Nothing();
        }
    }

    return members;
}

// Validate the shape of the setting before resolving its names against the FROM inputs.
bool ValidateYqlWithoutSetting(TExprNode& setting, TExprContext& ctx) {
    // The setting holds a list of (alias, name) entries and an optional IF EXISTS marker.
    if (!EnsureTupleMinSize(setting, 2, ctx) ||
        !EnsureTupleMaxSize(setting, 3, ctx) ||
        !EnsureTuple(*setting.Child(1), ctx)) {
        return false;
    }

    for (const auto& column : setting.Child(1)->Children()) {
        if (!EnsureTupleSize(*column, 2, ctx) ||
            !EnsureAtom(column->Head(), ctx) ||
            !EnsureAtom(column->Tail(), ctx)) {
            return false;
        }
    }

    if (setting.ChildrenSize() == 3 &&
        (!EnsureAtom(*setting.Child(2), ctx) || setting.Child(2)->Content() != "if_exists")) {
        ctx.AddError(TIssue(ctx.GetPosition(setting.Child(2)->Pos()), "Expected if_exists"));
        return false;
    }

    return true;
}

} // namespace NYql::NTypeAnnImpl
