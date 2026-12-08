#include "kqp_rbo_lowering.h"

#include <ydb/core/kqp/tracing/kqp_compile_trace.h>

#include <ydb/core/kqp/host/new_parser/kqp_new_parser.h>
#include <ydb/core/kqp/host/new_parser/kqp_query_sharing.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_utils.h>
#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <util/stream/str.h>
#include <util/string/cast.h>

#include <algorithm>

namespace NKikimr::NKqp::NNewYql {
namespace {

using namespace NYql;
using TRboExpression = NKqp::TExpression;
using TBindings = THashMap<TColumnId, TInfoUnitId>;

// Bindings translate frontend column identities into the IUs produced by this
// operator. They can include hidden inputs needed by ORDER BY until the final
// query boundary narrows the result to projected columns.
struct TRelation {
    TIntrusivePtr<IOperator> Op;
    TBindings Bindings;
};

// One producer can have several CTE consumers. A replicate hub shares the
// producer while assigning independent IU identities to additional ports.
struct TSharedQuery {
    TIntrusivePtr<TReplicate> Hub;
    TBindings Outputs;
};

struct TSharedSource {
    TIntrusivePtr<TReplicate> Hub;
    TVector<TInfoUnitId> Outputs;
};

class TLowerer {
public:
    TLowerer(const TScriptAST& script, const TResolvedNames& names, const TAnnotatedAst& annotations,
        TExprContext& ctx, const TRboTableLookup& tables, TCompileTrace* trace)
        : Script(script), Names(names), Annotations(annotations), Ctx(ctx), Tables(tables), Trace(trace)
    {
        TCompileTraceScope indexTrace(Trace, TCompileTraceLevels::Detail, "Index native lowering inputs");
        for (TColumnId id = 0; id < names.Columns.size(); ++id) {
            if (const auto* source = names.Columns[id].Source) { SourceColumns[source].push_back(id); }
        }
        for (const auto& [query, outputs] : names.QueryOutputs) {
            for (const auto id : outputs) { OutputQueries[id] = query; }
        }
        for (const auto& [name, query] : names.NamedQueries) {
            Y_UNUSED(name);
            NamedQueries.insert(query);
        }
        for (const auto& [source, query] : names.NamedSources) {
            if (source->Alias) { ++SharedSourceUses[query][SourceSharingKey(*source)]; }
        }
    }

    // Only this outer boundary creates the result contract and owns PlanProps.
    // Subqueries return relations so their IUs live in the same registry as the
    // parent plan, even when their producer is shared.
    TIntrusivePtr<TOpRoot> Run(const TQuery& query, bool orderedColumns) {
        auto relation = Query(query, {}, true);
        auto outputIds = Names.QueryOutputs.at(&query);
        const auto* select = std::get_if<TSelect>(&query.Body);
        if (!select) {
            // RewriteSelect's terminal set item supplies the presentation order.
            // This does not change the name-based alignment of branch values.
            const auto* last = &query;
            while (const auto* set = std::get_if<TSetOperation>(&last->Body)) { last = set->Right.get(); }
            THashMap<TString, TColumnId> byName;
            for (const auto id : outputIds) { byName.emplace(Names.Columns[id].Name, id); }
            outputIds.clear();
            for (const auto id : Names.QueryOutputs.at(last)) { outputIds.push_back(byName.at(Names.Columns[id].Name)); }
        }
        Props.UnorderedResult = query.OrderBy.empty() && (!select || select->OrderBy.empty());
        // Match RewriteSelect's presentation order for a plain SELECT *.
        if (!orderedColumns && select && select->Columns.size() == 1
            && Names.Stars.contains(select->Columns.front().Expression.get())) {
            std::stable_sort(outputIds.begin(), outputIds.end(), [&](auto a, auto b) {
                return Names.Columns[a].Name < Names.Columns[b].Name;
            });
        }
        TOrderedIUs<TString> columns;
        for (const auto id : outputIds) { columns.Append(relation.Bindings.at(id), Names.Columns[id].Name); }
        TVector<TString> columnHints;
        // SQL v1 omits presentation hints for star projections. The actual
        // output schema remains in Columns, independently of these hints.
        const bool hasStar = select && std::any_of(select->Columns.begin(), select->Columns.end(),
            [&](const auto& column) { return Names.Stars.contains(column.Expression.get()); });
        if (select && !hasStar) {
            for (const auto& [id, name] : columns.Items()) {
                Y_UNUSED(id);
                columnHints.push_back(name);
            }
        }
        auto root = MakeIntrusive<TOpRoot>(std::move(relation.Op), Pos(query.Range), std::move(columns), std::move(columnHints));
        // Expressions hold a pointer to their plan properties. Moving ownership
        // into the returned root requires rebinding every expression before the
        // short-lived lowerer and its original Props member are destroyed.
        return Finish(std::move(root));
    }

    TIntrusivePtr<TOpRoot> RunWrite(const TWriteStatement& write, const TRboWriteSettings& settings) {
        ShareEquivalentQueries = false;
        const auto pos = Pos(write.Target->Range);
        const auto& metadata = *Names.Tables.at(write.Target.get());
        const auto table = Tables(metadata);
        if (table.StorageType != NYql::EStorageType::RowStorage) {
            Unsupported(write.Target->Range, "native column-table writes");
        }
        TRelation relation;
        if (const auto* rows = Annotations.WriteRows.FindPtr(&write)) {
            TUnorderedIUs ius;
            for (const auto id : SourceColumns.at(write.Target.get())) {
                const auto& name = Names.Columns[id].Name;
                if (!(*rows)->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>()->FindItemType(name)) { continue; }
                const auto iu = Props.InfoUnitRegistry.Add(TInfoUnit("", name));
                ius.Add(iu);
                relation.Bindings[id] = iu;
            }
            relation.Op = MakeIntrusive<TOpEmptySource>(pos, *rows, std::move(ius));
        } else {
            relation = write.Input ? Query(*write.Input) : Source(*write.Target);
        }
        const bool searched = !write.Input && write.Rows.empty();
        const bool oldAndNewRows = searched && write.Kind == EWriteKind::Update
            && metadata.HasWriteIndexes && !metadata.HasComplexWriteIndexes;
        if (!searched) {
            // SQL's write source projects into its own binding scope before
            // destination coercions. Let RBO remove these copies after typing,
            // preserving the same annotation lifecycle as imported write plans.
            TMapIUs copies;
            THashMap<TInfoUnitId, TInfoUnitId> projected;
            TVector<TColumnId> columns;
            for (const auto& [column, id] : relation.Bindings) { Y_UNUSED(id); columns.push_back(column); }
            std::sort(columns.begin(), columns.end(), [&](auto a, auto b) { return Names.Columns[a].Name < Names.Columns[b].Name; });
            for (const auto column : columns) {
                auto& input = relation.Bindings.at(column);
                auto [it, inserted] = projected.emplace(input, TInfoUnitId{});
                if (inserted) {
                    it->second = Props.InfoUnitRegistry.AddCopy(input);
                    copies.Add(it->second, MakeColumnAccess(input, pos, &Ctx, &Props));
                }
                input = it->second;
            }
            relation.Op = MakeIntrusive<TOpMap>(relation.Op, pos, std::move(copies));
        }
        if (searched) {
            // Provider-generated reads for conditional writes have no SQL alias.
            CastOperator<TOpRead>(relation.Op)->Alias.clear();
            // Conditional writes retain their typed NULL-to-false predicate,
            // including the unconditional true filter when WHERE is absent.
            auto predicate = write.Where ? Expression(*write.Where, relation.Bindings)
                : MakeConstant("Bool", "true", pos, &Ctx);
            relation.Op = MakeIntrusive<TOpFilter>(relation.Op, pos, predicate);
        }
        TMapIUs values, defaults;
        TEffectOptions options;
        const auto isKey = [&](const TString& name) {
            return std::find(metadata.KeyColumns.begin(), metadata.KeyColumns.end(), name) != metadata.KeyColumns.end();
        };
        const auto storedValue = [&](const TString& name) {
            for (const auto id : SourceColumns.at(write.Target.get())) {
                if (Names.Columns[id].Name == name && Names.Columns[id].MetadataColumnId) {
                    return MakeColumnAccess(relation.Bindings.at(id), pos, &Ctx, &Props);
                }
            }
            Y_ENSURE(false, "Missing stored write column " << name);
        };
        const auto add = [&](const TString& name, TRboExpression expression, bool defaultValue = false) {
            const auto id = Props.InfoUnitRegistry.Add(TInfoUnit("", name));
            (defaultValue ? defaults : values).Add(id, std::move(expression));
            options.Columns.Append(id, name);
        };
        auto writes = Annotations.Writes.at(&write);
        std::sort(writes.begin(), writes.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
        if (searched && write.Kind == EWriteKind::Delete && metadata.HasWriteIndexes) {
            // The index sink can delete directly when supplied the old row.
            auto columns = metadata.Columns;
            std::sort(columns.begin(), columns.end(), [](const auto& a, const auto& b) { return a.Name < b.Name; });
            for (const auto& column : columns) { add(column.Name, storedValue(column.Name)); }
        } else if (searched && write.Kind == EWriteKind::Update) {
            THashSet<TString> updated;
            TExprNode::TListType assignments;
            for (const auto& [name, expression] : writes) {
                updated.insert(name);
                if (!isKey(name)) {
                    assignments.push_back(Ctx.NewList(pos, {Ctx.NewAtom(pos, name),
                        AnnotatedExpression(expression, write.Target->Range, relation.Bindings).GetExpressionBody()}));
                }
            }
            auto updateStruct = Ctx.NewCallable(pos, "AsStruct", std::move(assignments));
            TExprNode::TListType newMembers;
            for (const auto& [name, expression] : writes) {
                Y_UNUSED(expression);
                auto value = isKey(name) ? storedValue(name).GetExpressionBody()
                    : Ctx.NewCallable(pos, "Member", {updateStruct, Ctx.NewAtom(pos, name)});
                if (oldAndNewRows) {
                    newMembers.push_back(Ctx.NewList(pos, {Ctx.NewAtom(pos, name), std::move(value)}));
                } else {
                    add(name, TRboExpression(std::move(value), &Ctx, &Props));
                }
            }
            if (oldAndNewRows) {
                // Match GetUpdateLookupColumns: retain old values needed for
                // RETURNING, changed index keys, or unchanged covering columns.
                THashSet<TString> oldColumns;
                for (const auto& name : Names.ReturningColumns.at(&write)) {
                    if (!updated.contains(name)) { oldColumns.insert(name); }
                }
                TVector<const TWriteIndexMetadata*> affected;
                bool needOld = !oldColumns.empty();
                for (const auto& index : metadata.WriteIndexes) {
                    if (!index.Synchronous) { continue; }
                    const bool keyChanged = std::any_of(index.KeyColumns.begin(), index.KeyColumns.end(),
                        [&](const auto& name) { return updated.contains(name) && !isKey(name); });
                    const bool dataChanged = std::any_of(index.DataColumns.begin(), index.DataColumns.end(),
                        [&](const auto& name) { return updated.contains(name); });
                    if (!keyChanged && !dataChanged) { continue; }
                    affected.push_back(&index);
                    needOld |= std::any_of(index.KeyColumns.begin(), index.KeyColumns.end(),
                        [&](const auto& name) { return !updated.contains(name) || !isKey(name); });
                }
                if (needOld) {
                    for (const auto* index : affected) {
                        for (const auto& name : index->KeyColumns) { if (!isKey(name)) { oldColumns.insert(name); } }
                        for (const auto& name : index->DataColumns) { if (!updated.contains(name)) { oldColumns.insert(name); } }
                    }
                }
                TVector<TString> orderedOld(oldColumns.begin(), oldColumns.end());
                std::sort(orderedOld.begin(), orderedOld.end());
                TExprNode::TListType oldMembers;
                for (const auto& name : orderedOld) {
                    oldMembers.push_back(Ctx.NewList(pos, {Ctx.NewAtom(pos, name), storedValue(name).GetExpressionBody()}));
                }
                add("new", TRboExpression(Ctx.NewCallable(pos, "AsStruct", std::move(newMembers)), &Ctx, &Props));
                add("old", TRboExpression(Ctx.NewCallable(pos, "AsStruct", std::move(oldMembers)), &Ctx, &Props));
            }
        } else {
            for (const auto& [name, expression] : writes) {
                // DELETE ON accepts extra input fields but passes only the key
                // to the sink; searched indexed DELETE uses the full row above.
                if (write.Kind == EWriteKind::Delete && !isKey(name)) { continue; }
                const bool defaultValue = !searched && expression.Inputs.empty()
                    && expression.Lambda->Tail().IsCallable("Nothing");
                add(name, AnnotatedExpression(expression, write.Target->Range, relation.Bindings), defaultValue);
            }
        }
        auto input = MakeIntrusive<TOpMap>(relation.Op, pos, std::move(values));
        // Missing-field defaults are added to the converted write row. Their
        // lambda schemas must include destination coercions before RBO moves
        // constants and removes copy maps, as in the provider's legacy rewrite.
        if (!defaults.Keys().Empty()) { input = MakeIntrusive<TOpMap>(input, pos, std::move(defaults)); }
        EEffectType kind;
        switch (write.Kind) {
            case EWriteKind::Insert:
                kind = metadata.HasWriteIndexes ? EEffectType::InsertRowsIndex : EEffectType::InsertRows;
                options.OnConflict = write.OnConflict;
                break;
            case EWriteKind::Upsert:
            case EWriteKind::Replace:
                kind = metadata.HasWriteIndexes
                    && (write.Kind == EWriteKind::Replace || metadata.NeedsWritePrecompute || !settings.EnableIndexStreamWrite)
                    ? EEffectType::UpsertRowsIndex : EEffectType::UpsertRows;
                if (write.Kind == EWriteKind::Replace) {
                    options.Settings = TVector<TExprNode::TPtr>{Ctx.NewList(pos, {
                        Ctx.NewAtom(pos, "Mode"), Ctx.NewAtom(pos, "replace")})};
                }
                break;
            case EWriteKind::Update:
                kind = EEffectType::UpdateRows;
                if (metadata.HasWriteIndexes) {
                    const bool affectsIndex = searched || std::any_of(metadata.WriteIndexes.begin(), metadata.WriteIndexes.end(),
                        [&](const auto& index) {
                            const auto written = [&](const TString& name) {
                                return std::any_of(writes.begin(), writes.end(), [&](const auto& column) { return column.first == name; });
                            };
                            return std::any_of(index.KeyColumns.begin(), index.KeyColumns.end(),
                                [&](const auto& name) { return !isKey(name) && written(name); })
                                || std::any_of(index.DataColumns.begin(), index.DataColumns.end(), written);
                        });
                    if (affectsIndex) { kind = EEffectType::UpdateRowsIndex; }
                }
                if (searched) {
                    // Searched UPDATE already reads the matching rows. With
                    // indexes the sink consumes the new/old row pair above.
                    // UPDATE ON still needs UpdateRows to check existence.
                    kind = metadata.HasComplexWriteIndexes ? EEffectType::UpdateRowsIndex : EEffectType::UpsertRows;
                    options.Settings = TVector<TExprNode::TPtr>{
                        Ctx.NewList(pos, {Ctx.NewAtom(pos, "Mode"),
                            Ctx.NewAtom(pos, settings.EnableIndexStreamWrite ? "update_conditional" : "upsert")}),
                        Ctx.NewList(pos, {Ctx.NewAtom(pos, "IsUpdate")}),
                        Ctx.NewList(pos, {Ctx.NewAtom(pos, "IsConditionalUpdate")})};
                } else if (kind == EEffectType::UpdateRowsIndex) {
                    options.Settings.emplace();
                    if (settings.EnableIndexStreamWrite) {
                        options.Settings->push_back(Ctx.NewList(pos, {Ctx.NewAtom(pos, "Mode"), Ctx.NewAtom(pos, "update")}));
                    }
                    options.Settings->push_back(Ctx.NewList(pos, {Ctx.NewAtom(pos, "IsUpdate")}));
                }
                break;
            case EWriteKind::Delete:
                kind = metadata.HasWriteIndexes ? EEffectType::DeleteRowsIndex : EEffectType::DeleteRows;
                break;
        }
        // Preserve the legacy effect contract, including explicit defaults.
        if (kind != EEffectType::UpdateRows) {
            if (kind != EEffectType::InsertRows) { options.IsBatch = false; }
            if (!options.Settings) { options.Settings.emplace(); }
            if (write.Kind == EWriteKind::Insert || write.Kind == EWriteKind::Upsert) {
                options.Settings->push_back(Ctx.NewList(pos, {Ctx.NewAtom(pos, "Mode"),
                    Ctx.NewAtom(pos, write.Kind == EWriteKind::Insert ? "insert" : "upsert")}));
            }
            if (write.Kind == EWriteKind::Delete && searched && !metadata.HasWriteIndexes) {
                options.Settings->push_back(Ctx.NewList(pos, {Ctx.NewAtom(pos, "IsConditionalDelete")}));
            }
        }
        if (options.Settings) {
            // These settings are validated atom lists, with Unit type just as
            // in YQL annotation. They bypass callable annotation in direct RBO.
            for (const auto& option : *options.Settings) {
                for (const auto& atom : option->Children()) { atom->SetTypeAnn(Ctx.MakeType<TUnitExprType>()); }
                option->SetTypeAnn(Ctx.MakeType<TUnitExprType>());
            }
        }
        auto returning = Names.ReturningColumns.at(&write);
        if (write.ReturningAll && !settings.OrderedColumns) { std::sort(returning.begin(), returning.end()); }
        for (const auto& name : returning) {
            options.ReturningColumns.Append(Props.InfoUnitRegistry.Add(TInfoUnit("", name)), name);
        }
        auto columns = options.ReturningColumns;
        auto effect = MakeIntrusive<TOpTableEffect>(input, pos, table.Table, kind, std::move(options));
        auto root = MakeIntrusive<TOpRoot>(effect, pos, std::move(columns), returning);
        Props.WithEffects = true;
        Props.WithReturning = !returning.empty();
        return Finish(std::move(root));
    }

private:
    TIntrusivePtr<TOpRoot> Finish(TIntrusivePtr<TOpRoot> root) {
        TCompileTraceScope finishTrace(Trace, TCompileTraceLevels::Detail, "Finalize native RBO operators");
        root->PlanProps = std::move(Props);
        for (const auto& item : IterateSubtreeWithSubplans(root.Get(), root->PlanProps)) { item.Current->BindExpressionPlanProps(&root->PlanProps); }
        root->RecomputeOutputIUsSubtree();
        root->ComputeParents();
        return root;
    }

    TPositionHandle Pos(const TSourceRange& range) {
        return Ctx.AppendPosition(TPosition(range.Column + 1, range.Line, Script.File));
    }

    [[noreturn]] void Unsupported(const TSourceRange& range, TStringBuf feature) const {
        ythrow TNewYqlParserFallback() << "New YQL RBO lowering does not support " << feature
            << " at " << Script.File << ":" << range.Line << ":" << range.Column + 1;
    }

    TString Identifier(const TIdentifier& id) const {
        const auto& s = id.Spelling;
        if (Script.AnsiLexer && s.StartsWith('"')) {
            TString result;
            for (size_t i = 1; i + 1 < s.size(); ++i) {
                result += s[i];
                if (s[i] == '"' && i + 2 < s.size() && s[i + 1] == '"') { ++i; }
            }
            return result;
        }
        if (s.StartsWith('`') || s.StartsWith('"') || s.StartsWith('\'')) {
            TString result;
            TStringOutput output(result);
            size_t read = 0;
            const TStringBuf atom(s.data() + 1, s.size() - 1);
            Y_ENSURE(UnescapeArbitraryAtom(atom, s[0], &output, &read) == EUnescapeResult::OK && read == atom.size());
            return result;
        }
        return s;
    }

    // Convert the annotation lambda's column arguments to Member(row, IU)
    // accesses in one RBO row lambda. Substitution uses node identity and retains
    // all rewrites/coercions produced by the existing type annotator.
    TRboExpression Expression(const TExpression& expression, const TBindings& bindings) {
        return AnnotatedExpression(Annotations.Expressions.at(&expression), expression.Range, bindings);
    }

    TRboExpression AnnotatedExpression(const TAnnotatedExpression& annotated, const TSourceRange& range, const TBindings& bindings) {
        const auto pos = annotated.Lambda->Pos();
        // Only newly imported subplan results belong to this expression. Reuse
        // the relational scope without copying all of its column bindings.
        TBindings subqueryBindings;
        // Subplan bindings are scalar inputs but have their own relational
        // producer. Captures are allocated by Query with local IU identities.
        // Lambda expansion and type rewrites can eliminate an input after its
        // initial binding. Import only subplans still referenced by the body.
        TNodeSet used;
        VisitExpr(annotated.Lambda->TailPtr(), [&](const TExprNode::TPtr& node) {
            if (node->IsArgument()) { used.insert(node.Get()); }
            return true;
        });
        for (size_t i = 0; i < annotated.Inputs.size(); ++i) {
            if (!used.contains(annotated.Lambda->Head().Child(i))) { continue; }
            const auto column = annotated.Inputs[i];
            const auto* subquery = Annotations.Subqueries.FindPtr(column);
            if (!subquery || bindings.contains(column)) { continue; }
            // Each scalar/IN/EXISTS sublink owns its imported producer in the
            // legacy pipeline. Sharing enclosing derived queries is separate;
            // do not merge independent sublink producers across those scopes.
            // Retain ORDER BY through decorrelation; RBO removes redundant sorts.
            auto producer = Query(*subquery->Query, bindings, true);
            const auto id = Props.InfoUnitRegistry.AddGenerated("subquery");
            TOrderedIUs<> tuple;
            std::optional<TInfoUnitId> result;
            auto kind = ESubplanType::EXPR;
            if (subquery->Kind == EAstSubquery::Exists) { kind = ESubplanType::EXISTS; }
            else { result = producer.Bindings.at(Names.QueryOutputs.at(subquery->Query).front()); }
            if (subquery->Kind == EAstSubquery::In) {
                kind = ESubplanType::IN_SUBPLAN;
                const auto comparison = Expression(*subquery->Comparison, bindings);
                if (!comparison.IsColumnAccess()) { Unsupported(range, "computed IN subquery input"); }
                tuple.Append(*comparison.GetRawInputIUs().begin());
            }
            const bool optionalResult = kind == ESubplanType::IN_SUBPLAN
                && Annotations.Columns[column]->IsOptionalOrNull();
            Props.Subplans.Add(id, producer.Op, kind, std::move(tuple), result, optionalResult);
            subqueryBindings[column] = id;
        }
        auto row = Ctx.NewArgument(pos, "row");
        TNodeOnNodeOwnedMap replacements;
        for (size_t i = 0; i < annotated.Inputs.size(); ++i) {
            // Do not allocate row accesses for inputs eliminated by annotation.
            if (!used.contains(annotated.Lambda->Head().Child(i))) { continue; }
            const auto* id = subqueryBindings.FindPtr(annotated.Inputs[i]);
            if (!id) { id = bindings.FindPtr(annotated.Inputs[i]); }
            if (id) {
                replacements[annotated.Lambda->Head().Child(i)] = Ctx.NewCallable(pos, "Member",
                    {row, Ctx.NewAtom(pos, *id)});
            }
        }
        auto body = Ctx.ReplaceNodes(annotated.Lambda->TailPtr(), replacements);
        // Nested lambdas may own legitimate arguments of their own. Exclude those
        // from the dangling-argument check; any remaining foreign argument means
        // a real dependency is unavailable in the current relational scope.
        TNodeSet locals;
        VisitExpr(body, [&](const TExprNode::TPtr& node) {
            if (node->IsLambda()) {
                for (const auto& arg : node->Head().Children()) { locals.insert(arg.Get()); }
            }
            return true;
        });
        VisitExpr(body, [&](const TExprNode::TPtr& node) {
            if (node->IsArgument() && node != row && !locals.contains(node.Get())) {
                Unsupported(range, "expression outside its relational scope");
            }
            return true;
        });
        return TRboExpression(Ctx.NewLambda(pos, Ctx.NewArguments(pos, {row}), std::move(body)), &Ctx, &Props);
    }

    TRboExpression Predicate(const TExpression& expression, const TBindings& bindings) {
        auto predicate = Expression(expression, bindings);
        const auto body = predicate.GetExpressionBody();
        // RBO predicates accept Optional<Bool>; physical filters supply the
        // NULL-to-false conversion. Keep comparisons visible to logical rules.
        if (body->IsCallable("Coalesce") && body->ChildrenSize() == 2
            && body->Tail().IsCallable("Bool") && body->Tail().Head().Content() == "false") {
            predicate = TRboExpression(body->HeadPtr(), &Ctx, &Props);
        }
        // SQL v1 exposes a flat conjunction at the filter boundary, including
        // conjuncts introduced while lowering LIKE. Keep scalar boolean trees
        // elsewhere intact (in particular CASE predicates and projections).
        const auto root = predicate.GetExpressionBody();
        if (!root->IsCallable("And")) { return predicate; }
        TExprNode::TListType conjuncts;
        const auto flatten = [&](const auto& self, const TExprNode::TPtr& node) -> void {
            if (node->IsCallable("And")) {
                for (const auto& child : node->Children()) { self(self, child); }
            } else {
                conjuncts.push_back(node);
            }
        };
        flatten(flatten, root);
        if (conjuncts.size() == root->ChildrenSize()) { return predicate; }
        // Reuse the row argument and scalar nodes. Splitting into separate row
        // lambdas and recombining would clone common subexpressions per term.
        return TRboExpression(Ctx.ChangeChild(*predicate.GetLambda(), 1,
            Ctx.NewCallable(root->Pos(), "And", std::move(conjuncts))), &Ctx, &Props);
    }

    // Recognize only nonnegative integral constants through the wrappers added
    // by count annotation. Dynamic expressions are left to runtime evaluation;
    // this is not a general constant folder.
    std::optional<ui64> LiteralCount(const TExprNode& node) const {
        if (node.IsCallable("Coalesce") || node.IsCallable("Just")
            || (node.IsCallable("Convert") && (node.Tail().IsAtom("Uint64")
                || (node.Tail().IsCallable("DataType") && node.Tail().Head().IsAtom("Uint64"))))) {
            return LiteralCount(node.Head());
        }
        if (node.IsCallable({"Int8", "Uint8", "Int16", "Uint16", "Int32", "Uint32", "Int64", "Uint64"})) {
            ui64 value;
            if (TryFromString(node.Head().Content(), value)) { return value; }
        }
        return std::nullopt;
    }

    TRboExpression Count(const TExpression& expression) {
        auto count = Expression(expression, {});
        // Like RewriteSelect's ProcessCount, expose integer literals before
        // RBO's limit/top-sort pushdown. Leave dynamic and nullable counts
        // intact, including their SQL LIMIT/OFFSET defaults.
        if (const auto literal = LiteralCount(*count.GetExpressionBody())) {
            return TRboExpression(Ctx.NewCallable(Pos(expression.Range), "Uint64",
                {Ctx.NewAtom(Pos(expression.Range), ToString(*literal))}), &Ctx, &Props);
        }
        // ProcessCount spells the dynamic count conversion with a type atom.
        const auto body = count.GetExpressionBody();
        if (body->IsCallable("Convert") && body->Tail().IsCallable("DataType")
            && body->Tail().Head().IsAtom("Uint64")) {
            return TRboExpression(Ctx.ChangeChild(*body, 1, Ctx.NewAtom(body->Pos(), "Uint64")), &Ctx, &Props);
        }
        return count;
    }

    // Aliases can add several layers of logical IDs without creating new values.
    // Follow their provenance until reaching an IU supplied by the current source.
    TInfoUnitId Input(TColumnId id, const TBindings& bindings) const {
        if (const auto* found = bindings.FindPtr(id)) { return *found; }
        Y_ENSURE(Names.Columns[id].Input, "Missing resolved input column " << id);
        return Input(*Names.Columns[id].Input, bindings);
    }

    // A CTE alias may point through renamed columns before reaching a query
    // output. Recover the producer from that provenance, not from table spelling.
    const TQuery& Producer(TColumnId id) const {
        if (const auto* query = OutputQueries.FindPtr(id)) { return **query; }
        Y_ENSURE(Names.Columns[id].Input, "Missing derived query output " << id);
        return Producer(*Names.Columns[id].Input);
    }

    // Cache the query producer once, then obtain a fresh consumer port per use.
    // The non-primary port's rebindings must also update the visible column map;
    // otherwise a self join would reference the first consumer's IUs on both sides.
    TRelation Reference(const TQuery& query) {
        auto it = Shared.find(&query);
        if (it == Shared.end()) {
            auto key = ShareEquivalentQueries ? QuerySharingKey(query, Names, Annotations) : std::nullopt;
            if (key) { *key = (NamedQueries.contains(&query) ? "named:" : "query:") + *key; }
            const auto* canonical = key ? EquivalentQueries.FindPtr(*key) : nullptr;
            if (canonical) {
                const auto& shared = Shared.at(*canonical);
                const auto& original = Names.QueryOutputs.at(*canonical);
                const auto& current = Names.QueryOutputs.at(&query);
                Y_ENSURE(original.size() == current.size());
                TBindings outputs;
                for (size_t i = 0; i < current.size(); ++i) { outputs[current[i]] = shared.Outputs.at(original[i]); }
                it = Shared.emplace(&query, TSharedQuery{shared.Hub, std::move(outputs)}).first;
            } else {
                auto relation = Query(query);
                if (NamedQueries.contains(&query)) {
                    // A named SQL query is a table expression: SQL v1 wraps its
                    // producer in an alias scope and a star projection before
                    // sharing it. Preserve both row boundaries until RBO removes
                    // copies; replicate ports retain their column provenance.
                    auto columns = Names.QueryOutputs.at(&query);
                    std::stable_sort(columns.begin(), columns.end(), [&](auto a, auto b) {
                        return Names.Columns[a].Name < Names.Columns[b].Name;
                    });
                    for (unsigned scope = 0; scope < 2; ++scope) {
                        TMapIUs definitions;
                        for (const auto column : columns) {
                            auto& input = relation.Bindings.at(column);
                            const auto output = Props.InfoUnitRegistry.Add(TInfoUnit("", Names.Columns[column].Name));
                            definitions.Add(output, MakeColumnAccess(input, Pos(query.Range), &Ctx, &Props));
                            input = output;
                        }
                        relation.Op = MakeIntrusive<TOpMap>(relation.Op, Pos(query.Range), std::move(definitions));
                    }
                }
                TBindings outputs;
                for (const auto id : Names.QueryOutputs.at(&query)) { outputs[id] = relation.Bindings.at(id); }
                it = Shared.emplace(&query, TSharedQuery{
                    TReplicate::Create(std::move(relation.Op), Pos(query.Range), Props.InfoUnitRegistry), std::move(outputs)}).first;
                // THashMap uses the hash only to select candidates. Its full
                // length-delimited key equality decides whether to share.
                if (key) { EquivalentQueries.emplace(*key, &query); }
            }
        }
        auto port = it->second.Hub->AddOutput();
        auto bindings = it->second.Outputs;
        if (!port->IsPrimary()) {
            const auto& rebindings = port->GetRebindings();
            for (auto& [column, id] : bindings) { Y_UNUSED(column); id = *rebindings.Find(id); }
        }
        return {std::move(port), std::move(bindings)};
    }

    TString SourceSharingKey(const TSource& source) const {
        auto columns = SourceColumns.at(&source);
        std::stable_sort(columns.begin(), columns.end(), [&](auto a, auto b) {
            return Names.Columns[a].Name < Names.Columns[b].Name;
        });
        TString key;
        const auto part = [&](TStringBuf value) { key += ToString(value.size()) + ":"; key.append(value.data(), value.size()); };
        part(Identifier(*source.Alias));
        for (const auto column : columns) {
            const auto& binding = Names.Columns[column];
            part(binding.Name);
            // Equal visible names can rename different producer slots. The
            // producer is fixed by the outer cache key, so its resolved column
            // IDs supply exact input identities for this alias projection.
            part(ToString(binding.Input ? *binding.Input : column));
        }
        return key;
    }

    TRelation Source(const TSource& source, bool shareAlias = true) {
        if (source.Sampling || !source.Hints.empty()) { Unsupported(source.Range, "sampling and table hints"); }
        const auto pos = Pos(source.Range);
        const auto* namedQuery = Names.NamedSources.FindPtr(&source);
        if (shareAlias && ShareEquivalentQueries && source.Alias && namedQuery
            && SharedSourceUses.at(*namedQuery).at(SourceSharingKey(source)) > 1) {
            // Repeated references to one named producer under the same explicit
            // alias also share the alias projection in SQL v1. This only shares
            // pure column copies over an already shared named producer, without
            // merging independently evaluated queries. The source schema is part
            // of the key; every use still gets fresh consumer bindings.
            auto columns = SourceColumns.at(&source);
            std::stable_sort(columns.begin(), columns.end(), [&](auto a, auto b) {
                return Names.Columns[a].Name < Names.Columns[b].Name;
            });
            auto key = SourceSharingKey(source);
            auto& cache = SharedSources[*namedQuery];
            auto it = cache.find(key);
            if (it == cache.end()) {
                auto relation = Source(source, false);
                TVector<TInfoUnitId> outputs;
                for (const auto column : columns) { outputs.push_back(relation.Bindings.at(column)); }
                it = cache.emplace(std::move(key), TSharedSource{
                    TReplicate::Create(std::move(relation.Op), pos, Props.InfoUnitRegistry), std::move(outputs)}).first;
            }
            auto port = it->second.Hub->AddOutput();
            TBindings bindings;
            for (size_t i = 0; i < columns.size(); ++i) {
                const auto input = it->second.Outputs.at(i);
                bindings[columns[i]] = port->IsPrimary() ? input : port->GetRebindings().At(input);
            }
            return {std::move(port), std::move(bindings)};
        }
        if (const auto* join = std::get_if<TJoin>(&source.Value)) {
            if (join->Natural || !join->Using.empty() || join->LeftAny || join->RightAny) {
                Unsupported(source.Range, "NATURAL, USING and ANY joins");
            }
            auto left = Source(*join->Left);
            auto right = Source(*join->Right);
            auto bindings = left.Bindings;
            bindings.insert(right.Bindings.begin(), right.Bindings.end());
            TJoinIUs keys;
            TVector<TRboExpression> filters;
            if (join->On) {
                auto predicate = Predicate(*join->On, bindings);
                // The legacy importer extracts only direct column equalities.
                // Keep computed comparisons in ON; the shared RBO rules decide
                // whether and where to materialize their operands.
                for (auto& term : predicate.SplitConjunct()) {
                    if (term.MaybeEquiJoinCondition()) {
                        TEquiJoinCondition condition(term);
                        auto a = condition.GetLeftIU(), b = condition.GetRightIU();
                        if (right.Op->GetOutputIUs().Contains(a) && left.Op->GetOutputIUs().Contains(b)) { std::swap(a, b); }
                        if (left.Op->GetOutputIUs().Contains(a) && right.Op->GetOutputIUs().Contains(b)) {
                            keys.Add(a, b);
                            continue;
                        }
                    }
                    filters.push_back(std::move(term));
                }
            }
            TString kind;
            switch (join->Kind) {
                case EJoinKind::Inner: kind = "Inner"; break;
                case EJoinKind::Cross: kind = "Cross"; break;
                case EJoinKind::Left: kind = "Left"; break;
                case EJoinKind::Right: kind = "Right"; break;
                case EJoinKind::Full: kind = "Full"; break;
                case EJoinKind::Exclusion: kind = "Exclusion"; break;
                case EJoinKind::LeftSemi: kind = "LeftSemi"; break;
                case EJoinKind::RightSemi: kind = "RightSemi"; break;
                case EJoinKind::LeftOnly: kind = "LeftOnly"; break;
                case EJoinKind::RightOnly: kind = "RightOnly"; break;
            }
            if (!JoinOutputsRight(kind)) { bindings = std::move(left.Bindings); }
            if (!JoinOutputsLeft(kind)) { bindings = std::move(right.Bindings); }
            return {MakeIntrusive<TOpJoin>(std::move(left.Op), std::move(right.Op), pos, kind,
                std::move(keys), filters), std::move(bindings)};
        }
        const auto& columns = SourceColumns[&source];
        TRelation result;
        // Allocate IUs for stored columns, then resolve alias IDs through Input.
        // Keep the complete read schema here; column pruning, ranges and physical
        // read properties belong to later RBO rules.
        if (const auto* metadata = Names.Tables.FindPtr(&source)) {
            const auto table = Tables(**metadata);
            if (!table.Table) { Unsupported(source.Range, "unavailable table metadata"); }
            TString alias = source.Alias ? Identifier(*source.Alias) : Identifier(std::get<TTable>(source.Value).Name);
            TUnorderedIUs ius;
            // The legacy read schema is a struct, whose fields are name-sorted.
            // Keep the same IU allocation order: join key pairs are ordered by
            // IU identity, which also determines physical hash key sequences.
            auto storedColumns = columns;
            std::stable_sort(storedColumns.begin(), storedColumns.end(), [&](auto a, auto b) {
                return Names.Columns[a].Name < Names.Columns[b].Name;
            });
            for (const auto id : storedColumns) {
                const auto& column = Names.Columns[id];
                if (column.MetadataColumnId) {
                    const auto iu = Props.InfoUnitRegistry.Add(TInfoUnit(alias, column.Name));
                    ius.Add(iu);
                    result.Bindings[id] = iu;
                }
            }
            result.Op = MakeIntrusive<TOpRead>(alias, std::move(ius), table.StorageType,
                table.Table, nullptr, nullptr, std::nullopt, std::nullopt, ESortDir::None, TPhysicalOpProps{}, pos);
        } else if (const auto* expression = std::get_if<TExpressionSource>(&source.Value)) {
            const auto& annotated = Annotations.Expressions.at(expression->Expression.get());
            Y_ENSURE(annotated.Inputs.empty());
            TUnorderedIUs ius;
            for (const auto id : columns) {
                if (Names.Columns[id].Input) { continue; }
                const auto iu = Props.InfoUnitRegistry.Add(TInfoUnit("", Names.Columns[id].Name));
                ius.Add(iu);
                result.Bindings[id] = iu;
            }
            result.Op = MakeIntrusive<TOpEmptySource>(pos, annotated.Lambda->TailPtr(), std::move(ius));
        } else {
            const auto* derived = std::get_if<TDerivedTable>(&source.Value);
            const auto* named = Names.NamedSources.FindPtr(&source);
            // Named preamble queries share the same producer/port machinery as
            // WITH CTEs. The source-to-query link was fixed at definition/use
            // resolution, so later redefinitions cannot retarget this read.
            result = Reference(named ? **named : derived ? *derived->Query : Producer(columns.front()));
        }
        TBindings visible;
        for (const auto id : columns) { visible[id] = Input(id, result.Bindings); }
        result.Bindings = std::move(visible);
        if (!Names.Tables.contains(&source)) {
            // Derived and AS_TABLE sources enter a fresh alias scope in the
            // legacy importer. Preserve that boundary until shared RBO rules
            // remove the copies, so consumers acquire the same annotations.
            auto ordered = columns;
            std::stable_sort(ordered.begin(), ordered.end(), [&](auto a, auto b) {
                return Names.Columns[a].Name < Names.Columns[b].Name;
            });
            TMapIUs definitions;
            THashMap<TInfoUnitId, TInfoUnitId> projected;
            const auto alias = source.Alias ? Identifier(*source.Alias) : TString();
            for (const auto column : ordered) {
                auto& input = result.Bindings.at(column);
                auto [it, inserted] = projected.emplace(input, TInfoUnitId{});
                if (inserted) {
                    it->second = Props.InfoUnitRegistry.Add(TInfoUnit(alias, Names.Columns[column].Name));
                    definitions.Add(it->second, MakeColumnAccess(input, pos, &Ctx, &Props));
                }
                input = it->second;
            }
            result.Op = MakeIntrusive<TOpMap>(result.Op, pos, std::move(definitions));
        }
        return result;
    }

    // Aggregate arguments and computed keys are mapped before aggregation.
    // Output bindings contain only keys/results, enforcing SQL grouping scope.
    void Grouping(const TQuery& query, TRelation& relation) {
        const auto* grouping = Annotations.Groupings.FindPtr(&query);
        if (!grouping) { return; }
        const auto pos = Pos(query.Range);
        TMapIUs definitions;
        TOrderedIUs<> keys;
        TAggregationIUs aggregates;
        TBindings outputs;
        const auto map = [&](TRboExpression expression, TStringBuf label) {
            // Legacy aggregation consumes a projection of keys and arguments.
            // Preserve those bindings until the shared RBO rules remove copies;
            // expressions above aggregation are typed against that input schema.
            const auto id = expression.IsColumnAccess()
                ? Props.InfoUnitRegistry.AddCopy(*expression.GetRawInputIUs().begin())
                : Props.InfoUnitRegistry.AddGenerated(label);
            definitions.Add(id, std::move(expression));
            return id;
        };
        for (const auto& [column, expression] : grouping->Keys) {
            const auto id = map(Expression(*expression, relation.Bindings), "group_key");
            keys.Append(id); outputs[column] = id;
        }
        for (const auto& aggregate : grouping->Aggregates) {
            auto argument = aggregate.Argument ? Expression(*aggregate.Argument, relation.Bindings)
                : TRboExpression(Ctx.NewCallable(pos, "Void", {}), &Ctx, &Props);
            if (aggregate.Key) {
                // The prototype extends RBO aggregation traits for MIN_BY and
                // MAX_BY. Keep this branch's optimizer and use explicit fallback.
                Unsupported(query.Range, "MIN_BY/MAX_BY require unsupported RBO aggregation traits");
            }
            const auto input = map(std::move(argument), "aggregate_argument");
            const auto output = Props.InfoUnitRegistry.AddGenerated("aggregate");
            aggregates.Add(output, TOpAggregationTraits{input, aggregate.Function, aggregate.Distinct});
            outputs[aggregate.Output] = output;
        }
        if (!definitions.Keys().Empty()) { relation.Op = MakeIntrusive<TOpMap>(relation.Op, pos, std::move(definitions)); }
        auto aggregate = MakeIntrusive<TOpAggregate>(relation.Op, std::move(aggregates), std::move(keys), EOpPhase::Undefined, false, pos);
        relation.Op = aggregate;
        if (!grouping->Sets.empty()) {
            TVector<TUnorderedIUs> sets;
            for (const auto& set : grouping->Sets) {
                TUnorderedIUs ius;
                for (const auto column : set) { ius.Add(outputs.at(column)); }
                sets.push_back(std::move(ius));
            }
            TMappedIUs<TInfoUnitId> indicators;
            for (const auto& [column, key] : grouping->Indicators) {
                const auto id = Props.InfoUnitRegistry.AddGenerated("grouping_indicator");
                indicators.Add(id, outputs.at(key));
                relation.Bindings[column] = id;
            }
            TMappedIUs<TInfoUnitId> columns;
            for (auto& [column, id] : outputs) {
                Y_UNUSED(column);
                const auto output = Props.InfoUnitRegistry.AddCopy(id);
                columns.Add(output, id); id = output;
            }
            relation.Op = MakeIntrusive<TOpGroupingSets>(aggregate, std::move(sets), std::move(columns), pos, std::move(indicators));
            for (const auto& [column, key] : grouping->Indicators) { Y_UNUSED(key); outputs[column] = relation.Bindings.at(column); }
        } else if (!grouping->Indicators.empty()) {
            TMapIUs constants;
            for (const auto& [column, key] : grouping->Indicators) {
                Y_UNUSED(key);
                const auto id = Props.InfoUnitRegistry.AddGenerated("grouping_indicator");
                constants.Add(id, MakeConstant("Uint64", "0", pos, &Ctx)); outputs[column] = id;
            }
            relation.Op = MakeIntrusive<TOpMap>(relation.Op, pos, std::move(constants));
        }
        TMapIUs payloads;
        for (const auto& aggregate : grouping->Aggregates) {
            if (!aggregate.Key) { continue; }
            auto row = Ctx.NewArgument(pos, "row");
            auto state = Ctx.NewCallable(pos, "Member", {row, Ctx.NewAtom(pos, outputs.at(aggregate.Output))});
            const auto payload = [&](TExprNode::TPtr tuple) {
                return Ctx.NewCallable(pos, "Nth", {std::move(tuple), Ctx.NewAtom(pos, "1")});
            };
            TExprNode::TPtr body;
            if (Annotations.Columns.at(aggregate.Output)->GetKind() == ETypeAnnotationKind::Null) {
                body = Ctx.NewCallable(pos, "Null", {});
            } else if (aggregate.OptionalState) {
                auto present = Ctx.NewArgument(pos, "state");
                auto value = payload(present);
                if (!Annotations.Expressions.at(aggregate.Argument).GetType()->IsOptionalOrNull()) {
                    value = Ctx.NewCallable(pos, "Just", {std::move(value)});
                }
                body = Ctx.NewCallable(pos, "IfPresent", {state,
                    Ctx.NewLambda(pos, Ctx.NewArguments(pos, {present}), std::move(value)),
                    Ctx.NewCallable(pos, "Nothing", {ExpandType(pos, *Annotations.Columns.at(aggregate.Output), Ctx)})});
            } else { body = payload(state); }
            const auto output = Props.InfoUnitRegistry.AddGenerated("aggregate_payload");
            payloads.Add(output, TRboExpression(Ctx.NewLambda(pos, Ctx.NewArguments(pos, {row}), std::move(body)), &Ctx, &Props));
            outputs[aggregate.Output] = output;
        }
        if (!payloads.Keys().Empty()) { relation.Op = MakeIntrusive<TOpMap>(relation.Op, pos, std::move(payloads)); }
        relation.Bindings = std::move(outputs);
        const auto* windows = Annotations.Windows.FindPtr(&query);
        if (!grouping->Aggregates.empty() && (!windows || windows->empty())) {
            // SQL v1's post-aggregate projection passes group keys through a
            // new row scope before the final SELECT projection. Window queries
            // build this scope together with their argument projection below.
            TMapIUs copies;
            for (const auto& [column, expression] : grouping->Keys) {
                Y_UNUSED(expression);
                auto& input = relation.Bindings.at(column);
                const auto output = Props.InfoUnitRegistry.AddCopy(input);
                copies.Add(output, MakeColumnAccess(input, pos, &Ctx, &Props));
                input = output;
            }
            for (const auto& [column, key] : grouping->Indicators) {
                Y_UNUSED(key);
                auto& input = relation.Bindings.at(column);
                const auto output = Props.InfoUnitRegistry.AddCopy(input);
                copies.Add(output, MakeColumnAccess(input, pos, &Ctx, &Props));
                input = output;
            }
            if (!copies.Keys().Empty()) { relation.Op = MakeIntrusive<TOpMap>(relation.Op, pos, std::move(copies)); }
        }
    }

    void Windows(const TQuery& query, TRelation& relation, THashMap<const TExpression*, TInfoUnitId>& projections) {
        const auto* windows = Annotations.Windows.FindPtr(&query);
        if (!windows) { return; }
        TVector<const TWindowSpecification*> order;
        THashMap<const TWindowSpecification*, TVector<const TAnnotatedWindow*>> groups;
        for (const auto& window : *windows) {
            auto& group = groups[window.Specification];
            if (group.empty()) { order.push_back(window.Specification); }
            group.push_back(&window);
        }
        struct TPreparedWindow {
            TPositionHandle Pos;
            TWindowIUs Functions;
            TOrderedIUs<> Partitions;
            TSortIUs Ordering;
            TOpWindowFrame Frame;
        };
        TVector<TPreparedWindow> prepared;
        TMapIUs definitions;
        const auto inputBindings = relation.Bindings;
        THashMap<TInfoUnitId, TInfoUnitId> groupedInputs;
        if (const auto* grouping = Annotations.Groupings.FindPtr(&query)) {
            // The post-aggregate projection supplies a new row scope to every
            // window. Its copies are observable in window expansion and cached
            // lambda row types even after redundant maps have been removed.
            TVector<TColumnId> columns;
            for (const auto& [column, expression] : grouping->Keys) { Y_UNUSED(expression); columns.push_back(column); }
            for (const auto& [column, key] : grouping->Indicators) { Y_UNUSED(key); columns.push_back(column); }
            std::sort(columns.begin(), columns.end());
            for (const auto column : columns) {
                const auto input = inputBindings.at(column);
                auto [it, inserted] = groupedInputs.emplace(input, TInfoUnitId{});
                if (inserted) {
                    it->second = Props.InfoUnitRegistry.AddCopy(input);
                    definitions.Add(it->second, MakeColumnAccess(input, Pos(query.Range), &Ctx, &Props));
                }
                relation.Bindings[column] = it->second;
            }
        }
        for (const auto* specificationPtr : order) {
            const auto& specification = *specificationPtr;
            const auto pos = Pos(specification.Range);
            const auto map = [&](TRboExpression expression) {
                if (expression.IsColumnAccess()) {
                    const auto input = *expression.GetRawInputIUs().begin();
                    if (const auto* copy = groupedInputs.FindPtr(input)) { return *copy; }
                    if (Annotations.Groupings.contains(&query)) {
                        // Materialize only aggregate outputs actually consumed
                        // by a window. An unused copy would leave a spurious
                        // binding on later replicate ports.
                        const auto copy = Props.InfoUnitRegistry.AddCopy(input);
                        definitions.Add(copy, std::move(expression));
                        groupedInputs[input] = copy;
                        for (const auto& [column, original] : inputBindings) {
                            if (original == input) { relation.Bindings[column] = copy; }
                        }
                        return copy;
                    }
                    return input;
                }
                const auto id = Props.InfoUnitRegistry.AddGenerated("window_argument");
                definitions.Add(id, std::move(expression)); return id;
            };
            TOrderedIUs<> partitions;
            TSortIUs ordering;
            for (const auto& key : specification.PartitionBy) { partitions.Append(map(Expression(*key.Expression, inputBindings))); }
            for (const auto& key : specification.OrderBy) {
                ordering.Append(map(Expression(*key.Expression, inputBindings)), TSortOrder{key.Direction != ESortDirection::Descending, true});
            }
            TWindowIUs functions;
            for (const auto* window : groups.at(specificationPtr)) {
                TOpWindowFunc function;
                function.Function = window->Function;
                function.Kind = window->Native ? EWindowFuncKind::Native : EWindowFuncKind::Aggregate;
                if (!window->Native) {
                    function.Arguments.Append(map(window->Argument ? Expression(*window->Argument, inputBindings)
                        : TRboExpression(Ctx.NewCallable(pos, "Void", {}), &Ctx, &Props)));
                }
                const auto id = Props.InfoUnitRegistry.AddGenerated("window_result");
                functions.Add(id, std::move(function));
                relation.Bindings[window->Output] = id;
            }
            TOpWindowFrame frame;
            frame.Type = specification.OrderBy.empty() ? EWindowFrameType::Rows : EWindowFrameType::Range;
            frame.EndKind = specification.OrderBy.empty() ? EWindowFrameBound::UnboundedFollowing : EWindowFrameBound::CurrentRow;
            if (specification.Frame) {
                const auto& syntax = *specification.Frame;
                frame.Type = syntax.Units == EWindowFrameUnits::Rows ? EWindowFrameType::Rows
                    : syntax.Units == EWindowFrameUnits::Range ? EWindowFrameType::Range : EWindowFrameType::Groups;
                const auto bound = [&](const TWindowBound& value, EWindowFrameBound& kind, ui64& offset) {
                    switch (value.Kind) {
                        case EWindowBoundKind::CurrentRow: kind = EWindowFrameBound::CurrentRow; break;
                        case EWindowBoundKind::Preceding: kind = EWindowFrameBound::Preceding; break;
                        case EWindowBoundKind::Following: kind = EWindowFrameBound::Following; break;
                        case EWindowBoundKind::UnboundedPreceding: kind = EWindowFrameBound::UnboundedPreceding; break;
                        case EWindowBoundKind::UnboundedFollowing: kind = EWindowFrameBound::UnboundedFollowing; break;
                    }
                    if (value.Offset) {
                        const auto literal = LiteralCount(*Count(*value.Offset).GetExpressionBody());
                        if (!literal) { Unsupported(value.Range, "nonconstant window bounds"); }
                        offset = *literal;
                    }
                };
                bound(syntax.Begin, frame.BeginKind, frame.BeginValue);
                if (syntax.End) { bound(*syntax.End, frame.EndKind, frame.EndValue); }
                else { frame.EndKind = EWindowFrameBound::CurrentRow; }
                // SQL v1 represents ROWS CURRENT ROW as a zero offset,
                // preceding at the beginning and following at the end.
                if (frame.Type == EWindowFrameType::Rows) {
                    if (frame.BeginKind == EWindowFrameBound::CurrentRow) { frame.BeginKind = EWindowFrameBound::Preceding; }
                    if (frame.EndKind == EWindowFrameBound::CurrentRow) { frame.EndKind = EWindowFrameBound::Following; }
                }
            }
            prepared.push_back({pos, std::move(functions), std::move(partitions), std::move(ordering), frame});
        }
        if (const auto* grouping = Annotations.Groupings.FindPtr(&query)) {
            THashSet<TColumnId> aggregates, windowOutputs;
            for (const auto& aggregate : grouping->Aggregates) { aggregates.insert(aggregate.Output); }
            for (const auto& window : *windows) { windowOutputs.insert(window.Output); }
            for (const auto& projection : std::get<TSelect>(query.Body).Columns) {
                if (Names.Stars.contains(projection.Expression.get())) { continue; }
                const auto& inputs = Annotations.Expressions.at(projection.Expression.get()).Inputs;
                const bool usesAggregate = std::any_of(inputs.begin(), inputs.end(), [&](auto id) { return aggregates.contains(id); });
                const bool usesWindow = std::any_of(inputs.begin(), inputs.end(), [&](auto id) { return windowOutputs.contains(id); });
                if (usesAggregate && !usesWindow && !projections.contains(projection.Expression.get())) {
                    const auto id = Props.InfoUnitRegistry.AddGenerated("aggregate_projection");
                    definitions.Add(id, Expression(*projection.Expression, inputBindings));
                    projections[projection.Expression.get()] = id;
                }
            }
        }
        // Every window argument is evaluated against the common input row.
        // Keep this projection below all windows, including windows that the
        // shared optimizer later expands into aggregates and replicate ports.
        if (!definitions.Keys().Empty()) {
            relation.Op = MakeIntrusive<TOpMap>(relation.Op, Pos(query.Range), std::move(definitions));
        }
        for (auto& window : prepared) {
            relation.Op = MakeIntrusive<TOpWindow>(relation.Op, window.Pos, std::move(window.Functions),
                std::move(window.Partitions), std::move(window.Ordering), window.Frame);
        }
    }

    void Limit(const TQuery& query, TRelation& relation) {
        if (!query.Limit && !query.Offset) { return; }
        const auto pos = Pos(query.Range);
        auto count = query.Limit ? Count(*query.Limit) : MakeConstant("Uint64", "18446744073709551615", pos, &Ctx);
        std::optional<TRboExpression> offset;
        if (query.Offset) { offset = Count(*query.Offset); }
        auto limit = MakeIntrusive<TOpLimit>(relation.Op, pos, TPhysicalOpProps{}, count, std::move(offset), EOpPhase::Undefined);
        const auto* select = std::get_if<TSelect>(&query.Body);
        limit->OrderedInput = !query.OrderBy.empty() || (select && !select->OrderBy.empty());
        relation.Op = std::move(limit);
    }

    void Distinct(const TVector<TColumnId>& outputIds, TPositionHandle pos, TRelation& result) {
        TOrderedIUs<> keys;
        TAggregationIUs aggregates;
        for (const auto column : outputIds) {
            const auto input = result.Bindings.at(column);
            keys.Append(input);
            const auto output = Props.InfoUnitRegistry.Add(TInfoUnit("", Names.Columns[column].Name));
            aggregates.Add(output, TOpAggregationTraits{input, "distinct"});
            result.Bindings[column] = output;
        }
        result.Op = MakeIntrusive<TOpAggregate>(result.Op, std::move(aggregates), std::move(keys), EOpPhase::Undefined, true, pos);
    }

    void Sort(const TVector<TSortSpecification>& orderBy, TPositionHandle pos, TRelation& relation) {
        if (!orderBy.empty()) {
            // Simple column keys reuse existing IUs; computed keys need hidden Map
            // definitions. These generated columns participate in sorting but never
            // appear in the query's externally visible output binding map.
            TMapIUs sortDefinitions;
            TSortIUs keys;
            for (const auto& sort : orderBy) {
                auto expression = Expression(*sort.Expression, relation.Bindings);
                TInfoUnitId id;
                if (expression.IsColumnAccess()) { id = *expression.GetRawInputIUs().begin(); }
                else {
                    id = Props.InfoUnitRegistry.AddGenerated("sort_key");
                    sortDefinitions.Add(id, std::move(expression));
                }
                // SQL v1 YqlSort uses nulls-first for both directions.
                keys.Append(id, TSortOrder{sort.Direction != ESortDirection::Descending, true});
            }
            if (!sortDefinitions.Keys().Empty()) {
                relation.Op = MakeIntrusive<TOpMap>(std::move(relation.Op), pos, std::move(sortDefinitions));
            }
            relation.Op = MakeIntrusive<TOpSort>(std::move(relation.Op), pos, std::move(keys));
        }
    }

    TRelation SetOperation(const TQuery& query, const TSetOperation& set, const TBindings& outer, bool orderedResult) {
        if (set.Op != ESetOperation::Union && set.Quantifier == ESetQuantifier::All) {
            Unsupported(query.Range, "INTERSECT/EXCEPT ALL multiplicities");
        }
        auto left = Query(*set.Left, outer), right = Query(*set.Right, outer);
        const auto& outputIds = Names.QueryOutputs.at(&query);
        const auto& [leftIds, rightIds] = Names.SetInputs.at(&query);
        const auto pos = Pos(query.Range);
        // Both operands must expose the common type computed by the existing
        // YQL annotator, including optionality and numeric widening.
        const auto widen = [&](TRelation& relation, const TVector<TColumnId>& ids, bool rightBranch) {
            TMapIUs definitions;
            for (size_t i = 0; i < ids.size(); ++i) {
                const auto* type = Annotations.Columns[outputIds[i]];
                if (IsSameAnnotation(*type, *Annotations.Columns[ids[i]])) { continue; }
                const auto* inputType = Annotations.Columns[ids[i]];
                if (rightBranch && set.Op != ESetOperation::Union
                    && IsSameAnnotation(*type, *Annotations.Columns[leftIds[i]])
                    && type->GetKind() == ETypeAnnotationKind::Data && inputType->GetKind() == ETypeAnnotationKind::Data) {
                    const auto outputSlot = type->Cast<TDataExprType>()->GetSlot();
                    const auto inputSlot = inputType->Cast<TDataExprType>()->GetSlot();
                    // INTERSECT/EXCEPT return the left value. For same-sign
                    // integer equality, the physical join already widens keys
                    // and uses width-independent hashes; no right-row cast is
                    // needed. Nullable StablePickle keys still require coercion.
                    if (IsDataTypeIntegral(outputSlot) && IsDataTypeIntegral(inputSlot)
                        && IsDataTypeSigned(outputSlot) == IsDataTypeSigned(inputSlot)) { continue; }
                }
                const auto id = Props.InfoUnitRegistry.AddGenerated("set_column");
                const auto& conversions = Annotations.SetConversions.at(&query)[i];
                definitions.Add(id, AnnotatedExpression(rightBranch ? conversions.second : conversions.first, query.Range, relation.Bindings));
                relation.Bindings[ids[i]] = id;
            }
            if (!definitions.Keys().Empty()) { relation.Op = MakeIntrusive<TOpMap>(relation.Op, pos, std::move(definitions)); }
        };
        widen(left, leftIds, false); widen(right, rightIds, true);
        TRelation result;
        if (set.Op == ESetOperation::Union) {
            TUnionAllIUs columns(TUnionInputPolicy{2});
            TVector<size_t> fieldOrder;
            for (size_t i = 0; i < outputIds.size(); ++i) { fieldOrder.push_back(i); }
            // Set operators export a struct, whose physical fields are sorted
            // by name. SQL presentation order remains in the output bindings.
            std::stable_sort(fieldOrder.begin(), fieldOrder.end(), [&](auto a, auto b) {
                return Names.Columns[outputIds[a]].Name < Names.Columns[outputIds[b]].Name;
            });
            for (const auto i : fieldOrder) {
                const auto id = Props.InfoUnitRegistry.Add(TInfoUnit("", Names.Columns[outputIds[i]].Name));
                TUnionInputRow row; row.Inputs = {left.Bindings.at(leftIds[i]), right.Bindings.at(rightIds[i])};
                columns.Add(id, std::move(row)); result.Bindings[outputIds[i]] = id;
            }
            result.Op = MakeIntrusive<TOpUnionAll>(left.Op, right.Op, pos, std::move(columns));
        } else {
            TMapIUs leftPickles, rightPickles;
            TJoinIUs keys;
            for (size_t i = 0; i < outputIds.size(); ++i) {
                auto a = left.Bindings.at(leftIds[i]), b = right.Bindings.at(rightIds[i]);
                result.Bindings[outputIds[i]] = a;
                if (Annotations.Columns[outputIds[i]]->IsOptionalOrNull()) {
                    const auto pickle = [&](TInfoUnitId input, TMapIUs& definitions) {
                        const auto id = Props.InfoUnitRegistry.AddGenerated("null_safe_key");
                        definitions.Add(id, MakeUnaryCallable("StablePickle", MakeColumnAccess(input, pos, &Ctx, &Props)));
                        return id;
                    };
                    a = pickle(a, leftPickles); b = pickle(b, rightPickles);
                }
                keys.Add(a, b);
            }
            if (!leftPickles.Keys().Empty()) {
                left.Op = MakeIntrusive<TOpMap>(left.Op, pos, std::move(leftPickles));
                right.Op = MakeIntrusive<TOpMap>(right.Op, pos, std::move(rightPickles));
            }
            result.Op = MakeIntrusive<TOpJoin>(left.Op, right.Op, pos,
                set.Op == ESetOperation::Intersect ? "LeftSemi" : "LeftOnly", std::move(keys));
        }
        if (set.Quantifier != ESetQuantifier::All) {
            // Match the legacy set-operation aggregate's physical key order.
            // SQL positions remain in outputIds and Bindings; struct type
            // annotation does not preserve projection order.
            auto distinctColumns = outputIds;
            std::stable_sort(distinctColumns.begin(), distinctColumns.end(), [&](auto a, auto b) {
                return Names.Columns[a].Name < Names.Columns[b].Name;
            });
            Distinct(distinctColumns, pos, result);
        }
        if (orderedResult || query.Limit || query.Offset) { Sort(query.OrderBy, pos, result); }
        Limit(query, result);
        return result;
    }

    TRboExpression StarColumn(const TExpression& star, TColumnId column, TPositionHandle pos, const TBindings& bindings) {
        const auto* coalesces = Names.StarCoalesces.FindPtr(&star);
        if (const auto* inputs = coalesces ? coalesces->FindPtr(column) : nullptr) {
            TExprNode::TListType arguments;
            for (const auto input : *inputs) {
                arguments.push_back(MakeColumnAccess(bindings.at(input), pos, &Ctx, &Props).GetExpressionBody());
            }
            return TRboExpression(Ctx.NewCallable(pos, "Coalesce", std::move(arguments)), &Ctx, &Props);
        }
        return MakeColumnAccess(bindings.at(column), pos, &Ctx, &Props);
    }

    void Having(const TQuery& query, TRelation& relation, THashMap<const TExpression*, TInfoUnitId>& projections) {
        const auto& select = std::get<TSelect>(query.Body);
        if (!select.Having) { return; }
        // HAVING sees SELECT aliases, but windows must consume only surviving
        // groups. Materialize just the aliases needed by the predicate (including
        // subquery captures), and reuse them in the final SELECT projection.
        THashSet<TColumnId> required;
        const auto require = [&](const auto& self, TColumnId column) -> void {
            if (relation.Bindings.contains(column) || !required.insert(column).second) { return; }
            if (const auto* subquery = Annotations.Subqueries.FindPtr(column)) {
                if (const auto* captures = Annotations.Captures.FindPtr(subquery->Query)) {
                    for (const auto& [captured, type] : *captures) { Y_UNUSED(type); self(self, captured); }
                }
                if (subquery->Comparison) {
                    for (const auto input : Annotations.Expressions.at(subquery->Comparison).Inputs) { self(self, input); }
                }
            }
        };
        for (const auto input : Annotations.Expressions.at(select.Having.get()).Inputs) { require(require, input); }

        const auto pos = Pos(select.Having->Range);
        const auto& outputIds = Names.QueryOutputs.at(&query);
        TMapIUs definitions;
        size_t index = 0;
        const auto add = [&](TColumnId column, TRboExpression expression) {
            const auto id = Props.InfoUnitRegistry.Add(TInfoUnit("", Names.Columns[column].Name));
            definitions.Add(id, std::move(expression));
            relation.Bindings[column] = id;
            return id;
        };
        for (const auto& projection : select.Columns) {
            if (const auto* star = Names.Stars.FindPtr(projection.Expression.get())) {
                for (const auto input : *star) {
                    const auto column = outputIds.at(index++);
                    if (required.contains(column)) { add(column, StarColumn(*projection.Expression, input, pos, relation.Bindings)); }
                }
            } else {
                const auto column = outputIds.at(index++);
                if (required.contains(column)) {
                    projections[projection.Expression.get()] = add(column, Expression(*projection.Expression, relation.Bindings));
                }
            }
        }
        if (!definitions.Keys().Empty()) { relation.Op = MakeIntrusive<TOpMap>(relation.Op, pos, std::move(definitions)); }
        relation.Op = MakeIntrusive<TOpFilter>(relation.Op, pos, Predicate(*select.Having, relation.Bindings));
    }

    // Build logical operators in SQL evaluation order: input, WHERE, grouping,
    // HAVING, windows, projection, DISTINCT, sorting, then count/offset.
    // A source-free SELECT uses EmptySource
    // as the singleton input on which constant projections are evaluated.
    TRelation Query(const TQuery& query, const TBindings& outer = {}, bool orderedResult = false) {
        const auto* select = std::get_if<TSelect>(&query.Body);
        if (!select) { return SetOperation(query, std::get<TSetOperation>(query.Body), outer, orderedResult); }
        if (select->AssumeOrderBy) { Unsupported(query.Range, "ASSUME ORDER BY"); }
        const auto pos = Pos(query.Range);
        TRelation relation = select->From ? Source(*select->From) : TRelation{MakeIntrusive<TOpEmptySource>(pos), {}};
        if (const auto* captures = Annotations.Captures.FindPtr(&query); captures && !captures->empty()) {
            TDependencyIUs dependencies;
            TVector<TColumnId> columns;
            for (const auto& [column, type] : *captures) { Y_UNUSED(type); columns.push_back(column); }
            std::stable_sort(columns.begin(), columns.end(), [&](auto a, auto b) {
                return Props.InfoUnitRegistry.Get(outer.at(a)).GetFullName()
                    < Props.InfoUnitRegistry.Get(outer.at(b)).GetFullName();
            });
            for (const auto column : columns) {
                const auto* type = captures->at(column);
                const auto input = outer.at(column);
                const auto local = Props.InfoUnitRegistry.AddCopy(input);
                dependencies.Add(local, TCapturedIU{input, type});
                relation.Bindings[column] = local;
            }
            relation.Op = MakeIntrusive<TOpAddDependencies>(relation.Op, pos, std::move(dependencies));
        }
        if (select->Where) {
            relation.Op = MakeIntrusive<TOpFilter>(std::move(relation.Op), pos, Predicate(*select->Where, relation.Bindings));
        }
        Grouping(query, relation);
        THashMap<const TExpression*, TInfoUnitId> projections;
        Having(query, relation, projections);
        Windows(query, relation, projections);
        TMapIUs definitions;
        TBindings outputs;
        THashMap<TInfoUnitId, TInfoUnitId> projectedInputs;
        const auto& outputIds = Names.QueryOutputs.at(&query);
        size_t index = 0;
        const auto add = [&](TRboExpression expression) {
            const auto column = outputIds.at(index++);
            const auto id = Props.InfoUnitRegistry.Add(TInfoUnit("", Names.Columns[column].Name));
            if (expression.IsColumnAccess()) { projectedInputs.emplace(*expression.GetRawInputIUs().begin(), id); }
            definitions.Add(id, std::move(expression));
            outputs[column] = id;
        };
        for (const auto& projection : select->Columns) {
            if (const auto* star = Names.Stars.FindPtr(projection.Expression.get())) {
                for (const auto id : *star) {
                    add(StarColumn(*projection.Expression, id, pos, relation.Bindings));
                }
            } else if (const auto* input = projections.FindPtr(projection.Expression.get())) {
                add(MakeColumnAccess(*input, pos, &Ctx, &Props));
            } else {
                add(Expression(*projection.Expression, relation.Bindings));
            }
        }
        Y_ENSURE(index == outputIds.size());
        // SQL projects hidden sort inputs alongside visible columns. Bind sort
        // expressions to that scope so later map fusion invalidates annotations
        // in the same way as for a legacy imported projection.
        THashSet<TColumnId> hiddenSortInputs;
        for (const auto& sort : select->OrderBy) {
            for (const auto column : Annotations.Expressions.at(sort.Expression.get()).Inputs) {
                if (outputs.contains(column) || !hiddenSortInputs.insert(column).second) { continue; }
                const auto* input = relation.Bindings.FindPtr(column);
                if (!input) { continue; } // A subquery result is imported at its use.
                auto [it, inserted] = projectedInputs.emplace(*input, TInfoUnitId{});
                if (inserted) {
                    it->second = Props.InfoUnitRegistry.AddCopy(*input);
                    definitions.Add(it->second, MakeColumnAccess(*input, pos, &Ctx, &Props));
                }
                relation.Bindings[column] = it->second;
            }
        }
        relation.Op = MakeIntrusive<TOpMap>(std::move(relation.Op), pos, std::move(definitions));
        // Map keeps input IUs alive as well as defining outputs. ORDER BY may use
        // an unprojected input column; discard those bindings only at a boundary
        // that removes them semantically, such as DISTINCT or the final result.
        for (const auto& [column, id] : outputs) { relation.Bindings[column] = id; }
        // DISTINCT exports fresh values just like the legacy importer, keeping
        // its physical distribution and aggregation traits consistent.
        if (select->Quantifier == ESetQuantifier::Distinct) {
            relation.Bindings = std::move(outputs);
            Distinct(outputIds, pos, relation);
            // SELECT DISTINCT exports a projection over the distinct aggregate.
            // Keep this row boundary for subsequent set-operand conversions.
            TMapIUs copies;
            for (const auto column : outputIds) {
                auto& input = relation.Bindings.at(column);
                const auto output = Props.InfoUnitRegistry.AddCopy(input);
                copies.Add(output, MakeColumnAccess(input, pos, &Ctx, &Props));
                input = output;
            }
            relation.Op = MakeIntrusive<TOpMap>(relation.Op, pos, std::move(copies));
            outputs = relation.Bindings;
        }
        // A subquery's order is not an output contract. Retain it only when
        // it determines which rows the same query's LIMIT/OFFSET selects.
        if (orderedResult || query.Limit || query.Offset) { Sort(select->OrderBy, pos, relation); }
        Limit(query, relation);
        relation.Bindings = std::move(outputs);
        return relation;
    }

    const TScriptAST& Script;
    const TResolvedNames& Names;
    const TAnnotatedAst& Annotations;
    TExprContext& Ctx;
    const TRboTableLookup& Tables;
    TCompileTrace* const Trace;
    TPlanProps Props;
    THashMap<const TSource*, TVector<TColumnId>> SourceColumns;
    THashMap<TColumnId, const TQuery*> OutputQueries;
    THashMap<const TQuery*, TSharedQuery> Shared;
    THashMap<TString, const TQuery*> EquivalentQueries;
    THashMap<const TQuery*, THashMap<TString, TSharedSource>> SharedSources;
    THashMap<const TQuery*, THashMap<TString, size_t>> SharedSourceUses;
    THashSet<const TQuery*> NamedQueries;
    bool ShareEquivalentQueries = true;
};

} // namespace

TIntrusivePtr<TOpRoot> LowerToRbo(const TQuery& query, const TScriptAST& script,
    const TResolvedNames& names, const TAnnotatedAst& annotations, TExprContext& ctx,
    const TRboTableLookup& tables, bool orderedColumns, TCompileTrace* trace)
{
    return TLowerer(script, names, annotations, ctx, tables, trace).Run(query, orderedColumns);
}

TIntrusivePtr<TOpRoot> LowerWriteToRbo(const TWriteStatement& write, const TScriptAST& script,
    const TResolvedNames& names, const TAnnotatedAst& annotations, TExprContext& ctx,
    const TRboTableLookup& tables, const TRboWriteSettings& settings, TCompileTrace* trace)
{
    return TLowerer(script, names, annotations, ctx, tables, trace).RunWrite(write, settings);
}

} // namespace NKikimr::NKqp::NNewYql
