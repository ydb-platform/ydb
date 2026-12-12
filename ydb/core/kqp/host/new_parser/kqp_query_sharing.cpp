#include "kqp_query_sharing.h"

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <util/string/cast.h>

#include <algorithm>

namespace NKikimr::NKqp::NNewYql {
namespace {

using namespace NYql;
using TSlots = THashMap<TColumnId, TString>;
using TArguments = THashMap<const TExprNode*, TString>;

struct TNotShareable {};

class TKeyBuilder {
public:
    TKeyBuilder(const TResolvedNames& names, const TAnnotatedAst& annotations)
        : Names(names), Annotations(annotations)
    {
        for (TColumnId id = 0; id < names.Columns.size(); ++id) {
            if (const auto* source = names.Columns[id].Source) { SourceColumns[source].push_back(id); }
        }
        for (const auto& [query, outputs] : names.QueryOutputs) {
            for (const auto id : outputs) { OutputQueries[id] = query; }
        }
    }

    TString Query(const TQuery& query) {
        if (const auto* found = Memo.FindPtr(&query)) { return *found; }
        if (!Active.insert(&query).second) { throw TNotShareable{}; }
        const auto* select = std::get_if<TSelect>(&query.Body);
        const auto* captures = Annotations.Captures.FindPtr(&query);
        const auto* windows = Annotations.Windows.FindPtr(&query);
        // LIMIT can pick different rows even when its expressions are pure.
        // Keep windows, grouping sets and compound queries out of this first
        // sharing implementation instead of guessing at their repeatability.
        if (!select || query.Limit || query.Offset || (captures && !captures->empty())
            || (windows && !windows->empty()) || !select->Windows.empty()) {
            throw TNotShareable{};
        }
        TString key;
        Put(key, "select-v1");
        Put(key, ToString(static_cast<unsigned>(select->Quantifier)));
        Put(key, ToString(select->CompactGroupBy));
        Put(key, ToString(static_cast<unsigned>(select->GroupQuantifier)));
        Put(key, select->GroupHint ? select->GroupHint->Spelling : TString());
        Put(key, ToString(select->AssumeOrderBy));
        TSlots slots;
        size_t nextSlot = 0;
        if (select->From) { Source(key, *select->From, slots, nextSlot); }
        else { Put(key, "singleton"); }
        Expression(key, select->Where.get(), slots);

        if (const auto* grouping = Annotations.Groupings.FindPtr(&query)) {
            if (!grouping->Sets.empty() || !grouping->Indicators.empty()) { throw TNotShareable{}; }
            Put(key, "group");
            TSlots grouped;
            Put(key, ToString(grouping->Keys.size()));
            for (const auto& [id, expression] : grouping->Keys) {
                Expression(key, expression, slots);
                grouped[id] = Slot(nextSlot++);
            }
            Put(key, ToString(grouping->Aggregates.size()));
            for (const auto& aggregate : grouping->Aggregates) {
                if (aggregate.Key) { throw TNotShareable{}; }
                Put(key, aggregate.Function);
                Put(key, ToString(aggregate.Distinct));
                Put(key, ToString(aggregate.OptionalState));
                Expression(key, aggregate.Argument, slots);
                Type(key, Annotations.Columns.at(aggregate.Output));
                grouped[aggregate.Output] = Slot(nextSlot++);
            }
            slots = std::move(grouped);
        } else {
            Put(key, "ungrouped");
        }

        Put(key, ToString(select->Columns.size()));
        for (const auto& projection : select->Columns) {
            Expression(key, projection.Expression.get(), slots);
        }
        const auto& outputs = Names.QueryOutputs.at(&query);
        Put(key, ToString(outputs.size()));
        for (const auto id : outputs) {
            Put(key, Names.Columns[id].Name);
            Type(key, Annotations.Columns.at(id));
            slots[id] = Slot(nextSlot++);
        }
        Expression(key, select->Having.get(), slots);
        Order(key, select->OrderBy, slots);
        Order(key, query.OrderBy, slots);
        Active.erase(&query);
        Memo.emplace(&query, key);
        return key;
    }

private:
    static void Put(TString& key, TStringBuf value) {
        // Expanding a shared expression DAG into a tree must not grow without
        // bound. Declining this optimization leaves ordinary lowering intact.
        constexpr size_t MaxKeyBytes = 1 << 20;
        if (value.size() > MaxKeyBytes || key.size() > MaxKeyBytes - value.size()) { throw TNotShareable{}; }
        key += ToString(value.size());
        key += ':';
        key.append(value.data(), value.size());
    }

    static TString Slot(size_t index) { return "column:" + ToString(index); }

    static void Type(TString& key, const TTypeAnnotationNode* type) {
        if (!type) { throw TNotShareable{}; }
        Put(key, FormatType(type));
    }

    void Scalar(TString& key, const TExprNode& node, TArguments& arguments, size_t depth) {
        if (node.IsWorld() || !node.IsCseeSafe()
            || NNodes::TCoNonDeterministicBase::Match(&node)
            || node.IsCallable({"Udf", "ScriptUdf", "SqlCall", "KqlSequencer"})) {
            throw TNotShareable{};
        }
        Put(key, ToString(static_cast<unsigned>(node.Type())));
        Type(key, node.GetTypeAnn());
        if (node.IsArgument()) {
            const auto* slot = arguments.FindPtr(&node);
            if (!slot) { throw TNotShareable{}; }
            Put(key, *slot);
            return;
        }
        if (node.IsLambda()) {
            auto nested = arguments;
            Put(key, ToString(node.Head().ChildrenSize()));
            for (size_t i = 0; i < node.Head().ChildrenSize(); ++i) {
                nested[node.Head().Child(i)] = "lambda:" + ToString(depth) + ":" + ToString(i);
                Type(key, node.Head().Child(i)->GetTypeAnn());
            }
            Put(key, ToString(node.ChildrenSize() - 1));
            for (size_t i = 1; i < node.ChildrenSize(); ++i) { Scalar(key, *node.Child(i), nested, depth + 1); }
            return;
        }
        if (node.IsAtom() || node.IsCallable()) { Put(key, node.Content()); }
        Put(key, ToString(node.ChildrenSize()));
        for (const auto& child : node.Children()) { Scalar(key, *child, arguments, depth); }
    }

    void Expression(TString& key, const TExpression* expression, const TSlots& slots) {
        if (!expression) { Put(key, "absent"); return; }
        Put(key, "expression");
        const auto* annotated = Annotations.Expressions.FindPtr(expression);
        if (!annotated) { throw TNotShareable{}; }
        TArguments arguments;
        for (size_t i = 0; i < annotated->Inputs.size(); ++i) {
            const auto id = annotated->Inputs[i];
            if (const auto* subquery = Annotations.Subqueries.FindPtr(id)) {
                // A scalar subquery has a distinct input identity containing its
                // complete producer key. Query rejects captures and unsafe reads
                // recursively; local column ordinals cannot alias this identity.
                TString input;
                Put(input, "subquery");
                Put(input, ToString(static_cast<unsigned>(subquery->Kind)));
                Put(input, Query(*subquery->Query));
                // IN depends on both its producer and the lookup expression.
                // Preserve the latter's resolved slots, including self-join
                // sides, when sharing the enclosing query.
                Expression(input, subquery->Comparison, slots);
                arguments[annotated->Lambda->Head().Child(i)] = std::move(input);
            } else if (const auto* slot = slots.FindPtr(id)) {
                arguments[annotated->Lambda->Head().Child(i)] = *slot;
            }
        }
        Scalar(key, annotated->Lambda->Tail(), arguments, 0);
    }

    void Order(TString& key, const TVector<TSortSpecification>& order, const TSlots& slots) {
        Put(key, ToString(order.size()));
        for (const auto& sort : order) {
            Put(key, ToString(static_cast<unsigned>(sort.Direction)));
            Expression(key, sort.Expression.get(), slots);
        }
    }

    const TQuery& Producer(TColumnId id) const {
        if (const auto* query = OutputQueries.FindPtr(id)) { return **query; }
        if (!Names.Columns[id].Input) { throw TNotShareable{}; }
        return Producer(*Names.Columns[id].Input);
    }

    void Source(TString& key, const TSource& source, TSlots& slots, size_t& nextSlot) {
        if (source.Sampling || !source.Hints.empty()) { throw TNotShareable{}; }
        Put(key, source.Alias ? source.Alias->Spelling : TString());
        Put(key, ToString(source.ColumnAliases.size()));
        for (const auto& alias : source.ColumnAliases) { Put(key, alias.Spelling); }
        if (const auto* join = std::get_if<TJoin>(&source.Value)) {
            if (join->Natural || !join->Using.empty() || join->LeftAny || join->RightAny) { throw TNotShareable{}; }
            Put(key, "join");
            Put(key, ToString(static_cast<unsigned>(join->Kind)));
            Source(key, *join->Left, slots, nextSlot);
            Source(key, *join->Right, slots, nextSlot);
            Expression(key, join->On.get(), slots);
            return;
        }
        if (const auto* table = Names.Tables.FindPtr(&source)) {
            const auto& metadata = **table;
            Put(key, "table");
            Put(key, metadata.Cluster);
            Put(key, metadata.Path);
            Put(key, ToString(metadata.OwnerId));
            Put(key, ToString(metadata.TableId));
            Put(key, ToString(metadata.SchemaVersion));
            Put(key, ToString(metadata.Columns.size()));
            for (const auto& column : metadata.Columns) {
                Put(key, column.Name);
                Put(key, ToString(column.Id));
                Put(key, column.Type);
                Put(key, ToString(column.NotNull));
            }
            Put(key, ToString(metadata.KeyColumns.size()));
            for (const auto& column : metadata.KeyColumns) { Put(key, column); }
        } else {
            Put(key, "derived");
            const TQuery* producer = nullptr;
            if (const auto* derived = std::get_if<TDerivedTable>(&source.Value)) { producer = derived->Query.get(); }
            else if (const auto* named = Names.NamedSources.FindPtr(&source)) { producer = *named; }
            else if (std::holds_alternative<TTable>(source.Value)) {
                const auto* columns = SourceColumns.FindPtr(&source);
                if (!columns || columns->empty()) { throw TNotShareable{}; }
                producer = &Producer(columns->front());
            }
            if (!producer) { throw TNotShareable{}; } // AS_TABLE is not a read producer in this cache.
            Put(key, Query(*producer));
        }
        auto columns = SourceColumns.Value(&source, TVector<TColumnId>{});
        std::stable_sort(columns.begin(), columns.end(), [&](auto a, auto b) { return Names.Columns[a].Name < Names.Columns[b].Name; });
        Put(key, ToString(columns.size()));
        for (const auto id : columns) {
            Put(key, Names.Columns[id].Name);
            Type(key, Annotations.Columns.at(id));
            slots[id] = Slot(nextSlot++);
        }
    }

    const TResolvedNames& Names;
    const TAnnotatedAst& Annotations;
    THashMap<const TSource*, TVector<TColumnId>> SourceColumns;
    THashMap<TColumnId, const TQuery*> OutputQueries;
    THashMap<const TQuery*, TString> Memo;
    THashSet<const TQuery*> Active;
};

} // namespace

std::optional<TString> QuerySharingKey(const TQuery& query, const TResolvedNames& names, const TAnnotatedAst& annotations) {
    try { return TKeyBuilder(names, annotations).Query(query); }
    catch (const TNotShareable&) { return std::nullopt; }
}

} // namespace NKikimr::NKqp::NNewYql
