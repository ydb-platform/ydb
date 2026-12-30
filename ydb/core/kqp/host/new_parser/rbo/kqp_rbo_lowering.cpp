#include "kqp_rbo_lowering.h"

#include <ydb/core/kqp/tracing/kqp_compile_trace.h>

#include <ydb/core/kqp/host/new_parser/kqp_new_parser.h>
#include <ydb/core/kqp/host/new_parser/kqp_query_sharing.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_utils.h>
#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <util/stream/str.h>
#include <util/string/cast.h>

#include <algorithm>

namespace NKikimr::NKqp::NNewYql {
namespace {

using namespace NYql;
using TRboExpression = NKqp::TExpression;
using TColumnMappings = THashMap<TColumnId, TInfoUnitId>;

// The operator tree contains RBO IU identities, but no frontend column IDs.
// Column mappings map resolved AST columns to the IUs available at this lowering stage;
// aliases can share an IU, while separate CTE consumers use different IUs.
// Hidden ORDER BY inputs remain bound until the query's output scope is sealed.
struct TOperatorWithColumnMappings {
    TIntrusivePtr<IOperator> Op;
    TColumnMappings ColumnMappings;
};

// Check only a stage's exposed SQL scope. Captured dependencies and scalar
// subplan results need not be ordinary outputs of the surrounding operator.
void AssertOutputScope(const TColumnMappings& mappings, const TVector<TColumnId>& columns) {
    Y_DEBUG_ABORT_UNLESS(mappings.size() == columns.size());
    for (const auto column : columns) { Y_DEBUG_ABORT_UNLESS(mappings.contains(column)); }
}

// HAVING and windows can materialize SELECT expressions before the final map.
// Return those definitions with the operator so later stages can reuse them.
struct TProjectionResult {
    TOperatorWithColumnMappings Operator;
    THashMap<const TExpression*, TInfoUnitId> MaterializedProjections;
};

// Owns producer hubs and consumer remapping, independently of source lowering.
// Producer identity is always reusable; equivalence is a separate, optional
// operation whose conservative key is supplied by the lowerer.
class TProducerSharing {
public:
    TProducerSharing(const TResolvedNames& names, TInfoUnitRegistry& registry)
        : Names(names), Registry(registry)
    {}

    bool HasProducer(const TQuery& query) const { return Queries.contains(&query); }

    bool ReuseEquivalentProducer(const TQuery& query, const TString& key) {
        const auto* canonical = EquivalentQueries.FindPtr(key);
        if (!canonical) { return false; }
        const auto& shared = Queries.at(*canonical);
        const auto& original = Names.QueryOutputs.at(*canonical);
        const auto& current = Names.QueryOutputs.at(&query);
        Y_ENSURE(original.size() == current.size());
        TColumnMappings outputs;
        for (size_t i = 0; i < current.size(); ++i) { outputs[current[i]] = shared.Outputs.at(original[i]); }
        Queries.emplace(&query, TSharedQuery{shared.Hub, std::move(outputs)});
        return true;
    }

    void RegisterProducer(const TQuery& query, const TOperatorWithColumnMappings& producer,
        TPositionHandle pos, const std::optional<TString>& key)
    {
        TColumnMappings outputs;
        for (const auto id : Names.QueryOutputs.at(&query)) { outputs[id] = producer.ColumnMappings.at(id); }
        Queries.emplace(&query, TSharedQuery{TReplicate::Create(producer.Op, pos, Registry), std::move(outputs)});
        // Full length-delimited key equality, rather than hash equality, decides
        // whether independently written queries can share this producer.
        if (key) { EquivalentQueries.emplace(*key, &query); }
    }

    TOperatorWithColumnMappings AcquireConsumer(const TQuery& query) {
        const auto& shared = Queries.at(&query);
        auto replicateOutput = shared.Hub->AddOutput();
        auto outputs = shared.Outputs;
        for (auto& [column, id] : outputs) { Y_UNUSED(column); id = ConsumerValue(*replicateOutput, id); }
        return {std::move(replicateOutput), std::move(outputs)};
    }

    bool HasAlias(const TQuery& query, const TString& key) const {
        const auto* aliases = Aliases.FindPtr(&query);
        return aliases && aliases->contains(key);
    }

    void RegisterAlias(const TQuery& query, const TString& key, const TVector<TColumnId>& columns,
        const TOperatorWithColumnMappings& producer, TPositionHandle pos)
    {
        TVector<TInfoUnitId> outputs;
        for (const auto column : columns) { outputs.push_back(producer.ColumnMappings.at(column)); }
        Aliases[&query].emplace(key, TSharedAlias{TReplicate::Create(producer.Op, pos, Registry), std::move(outputs)});
    }

    TOperatorWithColumnMappings AcquireAliasConsumer(const TQuery& query, const TString& key,
        const TVector<TColumnId>& columns)
    {
        const auto& shared = Aliases.at(&query).at(key);
        Y_ENSURE(columns.size() == shared.Outputs.size(), "Shared alias output slots changed");
        auto replicateOutput = shared.Hub->AddOutput();
        TColumnMappings outputs;
        for (size_t i = 0; i < columns.size(); ++i) { outputs[columns[i]] = ConsumerValue(*replicateOutput, shared.Outputs[i]); }
        return {std::move(replicateOutput), std::move(outputs)};
    }

private:
    static TInfoUnitId ConsumerValue(TOpReplicate& replicateOutput, TInfoUnitId producer) {
        const auto output = replicateOutput.IsPrimary() ? producer : replicateOutput.GetRebindings().At(producer);
        Y_DEBUG_ABORT_UNLESS(replicateOutput.GetOutputIUs().Contains(output));
        Y_DEBUG_ABORT_UNLESS(replicateOutput.IsPrimary() || output != producer);
        return output;
    }

    struct TSharedQuery {
        TIntrusivePtr<TReplicate> Hub;
        TColumnMappings Outputs;
    };
    struct TSharedAlias {
        TIntrusivePtr<TReplicate> Hub;
        // Ordered producer slots, remapped to each source's frontend column IDs.
        TVector<TInfoUnitId> Outputs;
    };

    const TResolvedNames& Names;
    TInfoUnitRegistry& Registry;
    THashMap<const TQuery*, TSharedQuery> Queries;
    THashMap<TString, const TQuery*> EquivalentQueries;
    THashMap<const TQuery*, THashMap<TString, TSharedAlias>> Aliases;
};

// Translates a resolved, annotated AST using one registry for the whole plan,
// including shared producers and expression subplans. Construction stages take
// const inputs and return new operator/mapping results; they can still allocate
// IUs, create expressions in Ctx, and update this lowerer's sharing caches.
// Column mappings describe the SQL scope visible to the next stage, which can be
// narrower than the set of IUs physically available from the operator.
class TLowerer {
public:
    // Index column ownership and query provenance once for this compilation.
    // Source lowering uses these indexes to resolve aliases and find producers;
    // repeated named-source aliases are counted before any sharing hubs exist.
    // The AST, resolved names and annotations are borrowed and stay unchanged.
    TLowerer(const TScriptAST& script, const TResolvedNames& names, const TAnnotatedAst& annotations,
        TExprContext& ctx, const TRboTableLookup& tables, TCompileTrace* trace)
        : Script(script), Names(names), Annotations(annotations), Ctx(ctx), Tables(tables), Trace(trace)
        , Sharing(names, Props.InfoUnitRegistry)
    {
        TCompileTraceScope indexTrace(Trace, TCompileTraceLevels::Detail, "Index native lowering inputs");
        for (TColumnId id = 0; id < names.Columns.size(); ++id) {
            if (const auto* source = names.Columns[id].Source) { SourceColumns[source].push_back(id); }
        }
        for (const auto& [name, query] : names.NamedQueries) {
            Y_UNUSED(name);
            NamedQueries.insert(query);
        }
        for (const auto& [source, query] : names.NamedSources) {
            // A star may hide every column, but the alias still has a schema.
            SourceColumns.try_emplace(source);
            if (source->Alias) { ++SharedSourceUses[query][SourceSharingKey(*source)]; }
        }
    }

    // Lower a top-level query and establish its externally visible result schema.
    // Query builds the subtree with ordering retained; this boundary translates
    // its output mappings into named, ordered root columns and presentation hints.
    // orderedColumns controls plain-star presentation, while set results follow
    // the terminal branch's column order to match RewriteSelect.
    // Finish transfers plan properties to the root. Nested Query calls never
    // create roots, so all producers and consumers use the same IU registry.
    TIntrusivePtr<TOpRoot> Run(const TQuery& query, bool orderedColumns) {
        auto plan = Query(query, {}, true);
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
        for (const auto id : outputIds) { columns.Append(plan.ColumnMappings.at(id), Names.Columns[id].Name); }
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
        } else if (const auto* set = std::get_if<TSetOperation>(&query.Body); set && query.OrderBy.empty()) {
            // Legacy wraps a name-based set with an outer ORDER BY in SELECT *,
            // so YqlSelectWriteOptions omits its presentation hints as well.
            columnHints = NamedSetColumnHints(*set);
        }
        auto root = MakeIntrusive<TOpRoot>(std::move(plan.Op), Pos(query.Range), std::move(columns), std::move(columnHints));
        // Expressions hold a pointer to their plan properties. Moving ownership
        // into the returned root requires rebinding every expression before the
        // short-lived lowerer and its original Props member are destroyed.
        return Finish(std::move(root));
    }

    // Lower an annotated write into its row-producing subtree, TableEffect and
    // result root. VALUES uses annotated rows, query writes use Query, and
    // searched UPDATE/DELETE read the target and apply the annotated predicate.
    // Maps apply destination conversions and defaults; indexed writes may need
    // both old and new values so the sink can maintain indexes and RETURNING.
    // Metadata and settings select the effect kind and provider options. The
    // root exports RETURNING columns and owns effect flags through Finish.
    // Equivalent-query sharing is disabled for this write; unsupported storage
    // requests frontend fallback before a completed plan can be returned.
    TIntrusivePtr<TOpRoot> RunWrite(const TWriteStatement& write, const TRboWriteSettings& settings) {
        ShareEquivalentQueries = false;
        const auto pos = Pos(write.Target->Range);
        const auto& metadata = *Names.Tables.at(write.Target.get());
        const auto table = Tables(metadata);
        if (table.StorageType != NYql::EStorageType::RowStorage) {
            Unsupported(write.Target->Range, "native column-table writes");
        }
        const bool searched = !write.Input && write.Rows.empty();
        const auto input = LowerWriteInput(write, searched);
        auto values = BuildWriteValues(write, metadata, searched, input);
        if (const auto* sequences = Annotations.WriteSequences.FindPtr(&write)) {
            TOrderedIUs<TString> generated;
            for (const auto& name : *sequences) {
                generated.Append(Props.InfoUnitRegistry.Add(TInfoUnit("", name)), name);
            }
            // Allocate once per final input row, using the existing sequencing
            // barrier and runtime connection. Explicit values bypass this step.
            values.Op = MakeIntrusive<TOpSequencer>(values.Op, pos, table.Table, values.Columns, generated);
            auto columns = std::move(values.Columns).Items();
            for (const auto& [id, name] : generated.Items()) { columns.emplace_back(id, name); }
            // The legacy importer takes effect columns from the sorted row schema.
            std::sort(columns.begin(), columns.end(), [](const auto& a, const auto& b) { return a.second < b.second; });
            values.Columns = TOrderedIUs<TString>(std::move(columns));
        }
        auto effect = SelectWriteEffect(write, metadata, searched, settings);
        auto returning = BuildReturningColumns(write, settings);
        effect.Options.Columns = std::move(values.Columns);
        effect.Options.ReturningColumns = returning.Columns;
        auto op = MakeIntrusive<TOpTableEffect>(values.Op, pos, table.Table, effect.Kind, std::move(effect.Options));
        auto root = MakeIntrusive<TOpRoot>(op, pos, std::move(returning.Columns), returning.Names);
        Props.WithEffects = true;
        Props.WithReturning = !returning.Names.empty();
        return Finish(std::move(root));
    }

private:
    TVector<TString> NamedSetColumnHints(const TSetOperation& set) const {
        const auto hasNamedProjection = [this](const TQuery& arm) {
            const auto* select = std::get_if<TSelect>(&arm.Body);
            return select && !arm.Parenthesized
                && std::all_of(select->Columns.begin(), select->Columns.end(), [this](const auto& item) {
                    return item.Alias || Names.ColumnReferences.contains(item.Expression.get());
                });
        };
        if (!hasNamedProjection(*set.Left) || !hasNamedProjection(*set.Right)) {
            return {};
        }

        // SQL v1's YqlSelectWriteOptions uses the first arm's projection order
        // for named set results and omits hints if that order matches the struct.
        // The operator's output bindings and presentation order are independent.
        TVector<TString> hints;
        for (const auto id : Names.QueryOutputs.at(set.Left.get())) {
            hints.push_back(Names.Columns[id].Name);
        }
        if (std::is_sorted(hints.begin(), hints.end())) {
            return {};
        }
        return hints;
    }

    struct TWriteValues {
        TIntrusivePtr<IOperator> Op;
        // Destination fields after conversion/defaults, including new/old row
        // structs when a searched indexed UPDATE needs both versions.
        TOrderedIUs<TString> Columns;
    };

    struct TWriteEffect {
        EEffectType Kind;
        TEffectOptions Options;
    };

    struct TReturningColumns {
        TOrderedIUs<TString> Columns;
        TVector<TString> Names;
    };

    // Establish the SQL input scope before destination coercions.
    TOperatorWithColumnMappings LowerWriteInput(const TWriteStatement& write, bool searched) {
        const auto pos = Pos(write.Target->Range);
        TOperatorWithColumnMappings plan;
        if (const auto* rows = Annotations.WriteRows.FindPtr(&write)) {
            TUnorderedIUs ius;
            for (const auto id : SourceColumns.at(write.Target.get())) {
                const auto& name = Names.Columns[id].Name;
                if (!(*rows)->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>()->FindItemType(name)) { continue; }
                const auto iu = Props.InfoUnitRegistry.Add(TInfoUnit("", name));
                ius.Add(iu);
                plan.ColumnMappings[id] = iu;
            }
            plan.Op = MakeIntrusive<TOpEmptySource>(pos, *rows, std::move(ius));
        } else {
            plan = write.Input ? Query(*write.Input) : Source(*write.Target);
        }
        if (!searched) {
            // SQL's write source projects into its own binding scope before
            // destination coercions. Let RBO remove these copies after typing,
            // preserving the same annotation lifecycle as imported write plans.
            TMapIUs copies;
            THashMap<TInfoUnitId, TInfoUnitId> projected;
            TVector<TColumnId> columns;
            for (const auto& [column, id] : plan.ColumnMappings) { Y_UNUSED(id); columns.push_back(column); }
            std::sort(columns.begin(), columns.end(), [&](auto a, auto b) { return Names.Columns[a].Name < Names.Columns[b].Name; });
            for (const auto column : columns) {
                auto& input = plan.ColumnMappings.at(column);
                auto [it, inserted] = projected.emplace(input, TInfoUnitId{});
                if (inserted) {
                    it->second = Props.InfoUnitRegistry.AddCopy(input);
                    copies.Add(it->second, MakeColumnAccess(input, pos, &Ctx, &Props));
                }
                input = it->second;
            }
            plan.Op = MakeIntrusive<TOpMap>(plan.Op, pos, std::move(copies));
        }
        if (searched) {
            // Provider-generated reads for conditional writes have no SQL alias.
            CastOperator<TOpRead>(plan.Op)->Alias.clear();
            // Conditional writes retain their typed NULL-to-false predicate,
            // including the unconditional true filter when WHERE is absent.
            auto predicate = write.Where ? Expression(*write.Where, plan.ColumnMappings)
                : MakeConstant("Bool", "true", pos, &Ctx);
            plan.Op = MakeIntrusive<TOpFilter>(plan.Op, pos, predicate);
        }
        return plan;
    }

    // Prepare converted/defaulted fields and any old/new row pair in the same
    // allocation order as the provider rewrite. The input scope stays unchanged.
    TWriteValues BuildWriteValues(const TWriteStatement& write, const TTableMetadata& metadata,
        bool searched, const TOperatorWithColumnMappings& plan)
    {
        const auto pos = Pos(write.Target->Range);
        const bool oldAndNewRows = searched && write.Kind == EWriteKind::Update
            && metadata.HasWriteIndexes && !metadata.HasComplexWriteIndexes;
        TMapIUs values, defaults;
        TOrderedIUs<TString> columns;
        const auto isKey = [&](const TString& name) {
            return std::find(metadata.KeyColumns.begin(), metadata.KeyColumns.end(), name) != metadata.KeyColumns.end();
        };
        const auto storedValue = [&](const TString& name) {
            for (const auto id : SourceColumns.at(write.Target.get())) {
                if (Names.Columns[id].Name == name && Names.Columns[id].MetadataColumnId) {
                    return MakeColumnAccess(plan.ColumnMappings.at(id), pos, &Ctx, &Props);
                }
            }
            Y_ENSURE(false, "Missing stored write column " << name);
        };
        const auto add = [&](const TString& name, TRboExpression expression, bool defaultValue = false) {
            const auto id = Props.InfoUnitRegistry.Add(TInfoUnit("", name));
            (defaultValue ? defaults : values).Add(id, std::move(expression));
            columns.Append(id, name);
        };
        auto writes = Annotations.Writes.at(&write);
        std::sort(writes.begin(), writes.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
        if (searched && write.Kind == EWriteKind::Delete && metadata.HasWriteIndexes) {
            // The index sink can delete directly when supplied the old row.
            auto columns = metadata.Columns;
            std::sort(columns.begin(), columns.end(), [](const auto& a, const auto& b) { return a.Name < b.Name; });
            for (const auto& column : columns) {
                if (!column.System) { add(column.Name, storedValue(column.Name)); }
            }
        } else if (searched && write.Kind == EWriteKind::Update) {
            THashSet<TString> updated;
            TExprNode::TListType assignments;
            for (const auto& [name, expression] : writes) {
                updated.insert(name);
                if (!isKey(name)) {
                    assignments.push_back(Ctx.NewList(pos, {Ctx.NewAtom(pos, name),
                        AnnotatedExpression(expression, write.Target->Range, plan.ColumnMappings).GetExpressionBody()}));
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
                add(name, AnnotatedExpression(expression, write.Target->Range, plan.ColumnMappings), defaultValue);
            }
        }
        auto input = MakeIntrusive<TOpMap>(plan.Op, pos, std::move(values));
        // Missing-field defaults are added to the converted write row. Their
        // lambda schemas must include destination coercions before RBO moves
        // constants and removes copy maps, as in the provider's legacy rewrite.
        if (!defaults.Keys().Empty()) { input = MakeIntrusive<TOpMap>(input, pos, std::move(defaults)); }
        return {std::move(input), std::move(columns)};
    }

    // Provider policy: INSERT/DELETE select indexed sinks when needed;
    // UPSERT/REPLACE additionally depend on precompute and stream-write mode.
    // UPDATE ON checks existence, whereas searched UPDATE already read its row.
    TWriteEffect SelectWriteEffect(const TWriteStatement& write, const TTableMetadata& metadata,
        bool searched, const TRboWriteSettings& settings)
    {
        const auto pos = Pos(write.Target->Range);
        TEffectOptions options;
        EEffectType kind;
        const auto& writes = Annotations.Writes.at(&write);
        const auto isKey = [&](const TString& name) {
            return std::find(metadata.KeyColumns.begin(), metadata.KeyColumns.end(), name) != metadata.KeyColumns.end();
        };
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
        return {kind, std::move(options)};
    }

    TReturningColumns BuildReturningColumns(const TWriteStatement& write, const TRboWriteSettings& settings) {
        TOrderedIUs<TString> columns;
        auto returning = Names.ReturningColumns.at(&write);
        if (write.ReturningAll && !settings.OrderedColumns) { std::sort(returning.begin(), returning.end()); }
        for (const auto& name : returning) {
            columns.Append(Props.InfoUnitRegistry.Add(TInfoUnit("", name)), name);
        }
        return {std::move(columns), std::move(returning)};
    }
    // Complete a newly constructed root after all operators and subplans exist.
    // Move the registry and other plan properties into the root, then rebind
    // expression pointers so none refer to this short-lived lowerer's Props.
    // Recompute output IUs and parent links for downstream RBO traversal. This
    // consumes Props and is the terminal step of either Run or RunWrite.
    TIntrusivePtr<TOpRoot> Finish(TIntrusivePtr<TOpRoot> root) {
        TCompileTraceScope finishTrace(Trace, TCompileTraceLevels::Detail, "Finalize native RBO operators");
        FinalizeRoot(*root, std::move(Props));
        return root;
    }

    // Register the AST location in the expression context used by RBO nodes.
    // AST columns are zero-based; diagnostic positions use one-based columns
    // and retain the script's file name and line number.
    TPositionHandle Pos(const TSourceRange& range) {
        return Ctx.AppendPosition(TPosition(range.Column + 1, range.Line, Script.File));
    }

    // Abort lowering with a source-located frontend-fallback request when RBO
    // cannot preserve a construct's semantics. The host decides whether fallback
    // is allowed; this method never returns a partially translated substitute.
    [[noreturn]] void Unsupported(const TSourceRange& range, TStringBuf feature) const {
        ythrow TNewYqlParserFallback() << "New YQL RBO lowering does not support " << feature
            << " at " << Script.File << ":" << range.Line << ":" << range.Column + 1;
    }

    // Decode the original identifier spelling for RBO aliases and sharing keys.
    // ANSI double quotes escape a quote by doubling it; other quoted forms use
    // YQL atom escaping. Unquoted names retain their spelling. Name resolution
    // has already happened, so this does not perform scope lookup or rebinding.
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

    bool HasRowTable() const {
        return std::ranges::any_of(Names.Tables, [](const auto& entry) {
            return entry.second->Kind == ETableKind::Row;
        });
    }

    // Lower one AST scalar expression in the supplied SQL column scope.
    // Its precomputed annotation supplies the rewritten lambda and ordered
    // input column IDs; AnnotatedExpression replaces those inputs with IU
    // accesses and imports any live subqueries. The returned expression retains
    // annotation coercions and refers to this lowerer's plan properties.
    TRboExpression Expression(const TExpression& expression, const TColumnMappings& columnMappings) {
        return AnnotatedExpression(Annotations.Expressions.at(&expression), expression.Range, columnMappings);
    }

    // Convert an annotated lambda into an RBO row expression without changing
    // the annotation or caller's column mappings. Replace live column arguments by
    // Member(row, IU) using node identity, preserving typed scalar rewrites.
    // Live scalar/IN/EXISTS inputs not already bound are recursively lowered and
    // registered in Props.Subplans; their result column mappings remain local here.
    // Outer captures use the supplied scope. Unresolved foreign arguments and
    // unsupported subquery shapes request fallback rather than leaving dangling
    // references; arguments owned by nested lambdas remain valid.
    TRboExpression AnnotatedExpression(const TAnnotatedExpression& annotated, const TSourceRange& range, const TColumnMappings& columnMappings) {
        const auto pos = annotated.Lambda->Pos();
        // Only newly imported subplan results belong to this expression. Reuse
        // the relational scope without copying all of its column mappings.
        TColumnMappings subqueryMappings;
        // Subplan column mappings are scalar inputs but have their own relational
        // producer. Captures are allocated by Query with local IU identities.
        // Lambda expansion and type rewrites can eliminate an input after its
        // initial binding. Import only subplans still referenced by the body.
        TNodeSet used;
        VisitExpr(annotated.Lambda->TailPtr(), [&](const TExprNode::TPtr& node) {
            if (node->IsArgument()) { used.insert(node.Get()); }
            // Native lowering bypasses RewriteSelect. Let it decide whether
            // these expressions require the YQL optimizer for their sources.
            if (const auto type = node->GetTypeAnn(); type && RemoveOptionalType(type)->GetKind() == ETypeAnnotationKind::Pg) {
                Unsupported(range, "PG expressions");
            }
            if (node->IsCallable("HybridRank") || (NNodes::TCoJsonQueryBase::Match(node.Get()) && HasRowTable())) {
                Unsupported(range, "hybrid search or row-table JSON functions");
            }
            return true;
        });
        for (size_t i = 0; i < annotated.Inputs.size(); ++i) {
            if (!used.contains(annotated.Lambda->Head().Child(i))) { continue; }
            const auto column = annotated.Inputs[i];
            const auto* subquery = Annotations.Subqueries.FindPtr(column);
            if (!subquery || columnMappings.contains(column)) { continue; }
            // A named query retains one producer across scalar and relational
            // uses, including volatile values. Independent inline sublinks keep
            // separate producers. Preserve their order through decorrelation.
            auto producer = NamedQueries.contains(subquery->Query)
                ? Reference(*subquery->Query) : Query(*subquery->Query, columnMappings, true);
            const auto id = Props.InfoUnitRegistry.AddGenerated("subquery");
            TOrderedIUs<> tuple;
            std::optional<TInfoUnitId> result;
            auto kind = ESubplanType::EXPR;
            if (subquery->Kind == EAstSubquery::Exists) { kind = ESubplanType::EXISTS; }
            else { result = producer.ColumnMappings.at(Names.QueryOutputs.at(subquery->Query).front()); }
            if (subquery->Kind == EAstSubquery::In) {
                kind = ESubplanType::IN_SUBPLAN;
                const auto comparison = Expression(*subquery->Comparison, columnMappings);
                if (!comparison.IsColumnAccess()) { Unsupported(range, "computed IN subquery input"); }
                tuple.Append(*comparison.GetRawInputIUs().begin());
            }
            const bool optionalResult = kind == ESubplanType::IN_SUBPLAN
                && Annotations.Columns[column]->IsOptionalOrNull();
            Props.Subplans.Add(id, producer.Op, kind, std::move(tuple), result, optionalResult);
            subqueryMappings[column] = id;
        }
        auto row = Ctx.NewArgument(pos, "row");
        TNodeOnNodeOwnedMap replacements;
        for (size_t i = 0; i < annotated.Inputs.size(); ++i) {
            // Do not allocate row accesses for inputs eliminated by annotation.
            if (!used.contains(annotated.Lambda->Head().Child(i))) { continue; }
            const auto* id = subqueryMappings.FindPtr(annotated.Inputs[i]);
            if (!id) { id = columnMappings.FindPtr(annotated.Inputs[i]); }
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

    // Lower WHERE/HAVING/ON expressions into the predicate shape RBO expects.
    // Remove the outer NULL-to-false Coalesce because the physical predicate
    // consumer supplies that behavior, and flatten top-level AND terms so join
    // extraction and filter rules can inspect individual conjuncts. Other scalar
    // structure and the caller's column mappings are preserved.
    TRboExpression Predicate(const TExpression& expression, const TColumnMappings& columnMappings) {
        auto predicate = Expression(expression, columnMappings);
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

    // Recognize a nonnegative integral literal through count-annotation wrappers
    // such as Just, Coalesce and conversion to Uint64. Return no value for a
    // dynamic expression or a literal that cannot be represented as ui64.
    // Count and window-frame lowering use this limited recognizer; it does not
    // rewrite the expression or attempt general arithmetic constant folding.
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

    // Lower a LIMIT/OFFSET or window-bound expression without row column mappings.
    // Expose recognized constants as Uint64 literals for limit/top-sort rules;
    // otherwise retain the annotated runtime expression and its NULL/default
    // handling. Normalize the Uint64 conversion's type argument to the spelling
    // used by legacy ProcessCount so both paths expose the same scalar shape.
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

    // Resolve a frontend column to an IU available in the supplied source scope.
    // Prefer a direct mapping; otherwise follow resolved Input links through
    // alias/projection layers until a mapped producer column is reached.
    // No IU is allocated and no mapping is changed. Missing provenance is an
    // invariant violation in the resolved input, rather than a name lookup miss.
    TInfoUnitId Input(TColumnId id, const TColumnMappings& columnMappings) const {
        if (const auto* found = columnMappings.FindPtr(id)) { return *found; }
        Y_ENSURE(Names.Columns[id].Input, "Missing resolved input column " << id);
        return Input(*Names.Columns[id].Input, columnMappings);
    }

    // Lower or reuse a derived/named query producer and return one consumer output.
    // Sharing caches the producer hub and its output mapping. When enabled,
    // equivalent deterministic queries can reuse a canonical producer, with
    // their own AST output IDs mapped to the canonical output slots.
    // Named queries retain the alias/projection boundaries expected by SQL v1.
    // Every call obtains a Replicate output and maps its query columns to that
    // output's IUs; additional consumers must not reuse the primary output's IDs,
    // otherwise self joins would refer to the same values on both sides.
    TOperatorWithColumnMappings Reference(const TQuery& query) {
        if (!Sharing.HasProducer(query)) {
            auto key = ShareEquivalentQueries ? QuerySharingKey(query, Names, Annotations) : std::nullopt;
            if (key) { *key = (NamedQueries.contains(&query) ? "named:" : "query:") + *key; }
            if (key && Sharing.ReuseEquivalentProducer(query, *key)) { return Sharing.AcquireConsumer(query); }
            auto plan = Query(query);
            if (NamedQueries.contains(&query)) {
                // A named SQL query is a table expression: SQL v1 wraps its
                // producer in an alias scope and a star projection before
                // sharing it. Preserve both row boundaries until RBO removes
                // copies; Replicate outputs retain their column provenance.
                auto columns = Names.QueryOutputs.at(&query);
                std::stable_sort(columns.begin(), columns.end(), [&](auto a, auto b) {
                    return Names.Columns[a].Name < Names.Columns[b].Name;
                });
                for (unsigned scope = 0; scope < 2; ++scope) {
                    TMapIUs definitions;
                    for (const auto column : columns) {
                        auto& input = plan.ColumnMappings.at(column);
                        const auto output = Props.InfoUnitRegistry.Add(TInfoUnit("", Names.Columns[column].Name));
                        definitions.Add(output, MakeColumnAccess(input, Pos(query.Range), &Ctx, &Props));
                        input = output;
                    }
                    plan.Op = MakeIntrusive<TOpMap>(plan.Op, Pos(query.Range), std::move(definitions));
                }
            }
            Sharing.RegisterProducer(query, plan, Pos(query.Range), key);
        }
        return Sharing.AcquireConsumer(query);
    }

    // Describe an explicit source alias projection within one producer's cache.
    // Include the decoded alias, visible column names and resolved input slots
    // in stable name order. Equal names alone cannot establish equivalence when
    // aliases rename different producer columns. Length prefixes delimit all
    // fields; the caller supplies the producer identity through the outer key.
    // Requires source.Alias and an indexed SourceColumns entry.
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

    // Translate a FROM source into an operator subtree and its visible mappings.
    // Tables become reads of the complete stored schema, expression sources use
    // EmptySource, and derived/named queries consume Reference's shared outputs.
    // Joins recursively lower both sides, extract direct equality keys from ON,
    // retain residual conditions, and expose only the sides returned by the join.
    // Alias resolution restricts mappings to this source's column IDs; derived
    // sources also receive copy maps to preserve their annotation boundaries.
    // Repeated named aliases can share that map. BuildSource constructs the
    // alias producer without requesting that same shared alias again.
    TOperatorWithColumnMappings Source(const TSource& source) {
        if (source.Sampling || !source.Hints.empty()) { Unsupported(source.Range, "sampling and table hints"); }
        const auto pos = Pos(source.Range);
        const auto* namedQuery = Names.NamedSources.FindPtr(&source);
        if (ShareEquivalentQueries && source.Alias && namedQuery
            && SharedSourceUses.at(*namedQuery).at(SourceSharingKey(source)) > 1) {
            // Repeated references to one named producer under the same explicit
            // alias also share the alias projection in SQL v1. This only shares
            // pure column copies over an already shared named producer, without
            // merging independently evaluated queries. The source schema is part
            // of the key; every use still gets fresh consumer column mappings.
            auto columns = SourceColumns.at(&source);
            std::stable_sort(columns.begin(), columns.end(), [&](auto a, auto b) {
                return Names.Columns[a].Name < Names.Columns[b].Name;
            });
            const auto key = SourceSharingKey(source);
            if (!Sharing.HasAlias(**namedQuery, key)) {
                const auto producer = BuildSource(source);
                Sharing.RegisterAlias(**namedQuery, key, columns, producer, pos);
            }
            return Sharing.AcquireAliasConsumer(**namedQuery, key, columns);
        }
        return BuildSource(source);
    }

    TOperatorWithColumnMappings BuildSource(const TSource& source) {
        const auto pos = Pos(source.Range);
        if (const auto* join = std::get_if<TJoin>(&source.Value)) {
            if (join->Natural || join->LeftAny || join->RightAny) {
                Unsupported(source.Range, "NATURAL and ANY joins");
            }
            auto left = Source(*join->Left);
            auto right = Source(*join->Right);
            auto columnMappings = left.ColumnMappings;
            columnMappings.insert(right.ColumnMappings.begin(), right.ColumnMappings.end());
            TJoinIUs keys;
            TVector<TRboExpression> filters;
            const auto addPredicate = [&](const TRboExpression& predicate) {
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
            };
            if (join->On) { addPredicate(Predicate(*join->On, columnMappings)); }
            if (const auto* conditions = Annotations.JoinConditions.FindPtr(&source)) {
                TMapIUs leftKeys, rightKeys;
                const auto keyIU = [&](TExprNode::TPtr value, IOperator& input, TMapIUs& definitions) {
                    TRboExpression expression(std::move(value), &Ctx, &Props);
                    Y_ENSURE(expression.GetInputIUs().IsSubsetOf(input.GetOutputIUs()));
                    if (expression.IsColumnAccess()) { return *expression.GetRawInputIUs().begin(); }
                    const auto id = Props.InfoUnitRegistry.AddGenerated("using_join_key");
                    definitions.Add(id, std::move(expression));
                    return id;
                };
                for (const auto& condition : *conditions) {
                    const auto equality = AnnotatedExpression(condition, source.Range, columnMappings).GetExpressionBody();
                    TExprNode::TPtr leftValue, rightValue;
                    if (equality->IsCallable("==")) {
                        leftValue = equality->HeadPtr();
                        rightValue = equality->TailPtr();
                    } else if (equality->IsCallable("Nothing")) {
                        // Comparing an untyped NULL is always unknown. Unequal
                        // constant keys preserve unmatched rows for every kind.
                        leftValue = Ctx.NewCallable(pos, "Bool", {Ctx.NewAtom(pos, "false")});
                        rightValue = Ctx.NewCallable(pos, "Bool", {Ctx.NewAtom(pos, "true")});
                    } else {
                        Unsupported(source.Range, "USING comparison without equijoin operands");
                    }
                    // USING is always an equijoin. Materialize normalized keys
                    // on their own inputs, retaining the original output keys.
                    // Nullable equalities must not become general join filters.
                    keys.Add(keyIU(std::move(leftValue), *left.Op, leftKeys),
                        keyIU(std::move(rightValue), *right.Op, rightKeys));
                }
                if (!leftKeys.Keys().Empty()) { left.Op = MakeIntrusive<TOpMap>(left.Op, pos, std::move(leftKeys)); }
                if (!rightKeys.Keys().Empty()) { right.Op = MakeIntrusive<TOpMap>(right.Op, pos, std::move(rightKeys)); }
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
            if (!JoinOutputsRight(kind)) { columnMappings = std::move(left.ColumnMappings); }
            if (!JoinOutputsLeft(kind)) { columnMappings = std::move(right.ColumnMappings); }
            TIntrusivePtr<IOperator> op = MakeIntrusive<TOpJoin>(std::move(left.Op), std::move(right.Op), pos, kind,
                std::move(keys), filters);
            if (const auto* usingColumns = Names.JoinUsing.FindPtr(&source)) {
                TMapIUs merged;
                for (const auto& key : *usingColumns) {
                    const auto id = Props.InfoUnitRegistry.AddGenerated("using_key");
                    merged.Add(id, AnnotatedExpression(Annotations.JoinColumns.at(key.Output), source.Range, columnMappings));
                    columnMappings[key.Output] = id;
                }
                op = MakeIntrusive<TOpMap>(std::move(op), pos, std::move(merged));
            }
            return {std::move(op), std::move(columnMappings)};
        }
        const auto& columns = SourceColumns[&source];
        TOperatorWithColumnMappings result;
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
                if (column.MetadataColumnId && !table.VirtualColumns.contains(column.Name)) {
                    const auto iu = Props.InfoUnitRegistry.Add(TInfoUnit(alias, column.Name));
                    ius.Add(iu);
                    result.ColumnMappings[id] = iu;
                }
            }
            result.Op = MakeIntrusive<TOpRead>(alias, std::move(ius), table.StorageType,
                table.Table, nullptr, nullptr, std::nullopt, std::nullopt, ESortDir::None, TPhysicalOpProps{}, pos);
            if (!table.VirtualColumns.empty()) {
                auto row = Ctx.NewArgument(pos, "row");
                TExprNode::TListType members;
                for (const auto id : storedColumns) {
                    const auto* iu = result.ColumnMappings.FindPtr(id);
                    if (!iu) { continue; }
                    members.push_back(Ctx.NewList(pos, {Ctx.NewAtom(pos, Names.Columns[id].Name),
                        Ctx.NewCallable(pos, "Member", {row, Ctx.NewAtom(pos, *iu)})}));
                }
                const auto physicalRow = Ctx.NewCallable(pos, "AsStruct", std::move(members));
                TMapIUs generated;
                for (const auto id : storedColumns) {
                    const auto* lambda = table.VirtualColumns.FindPtr(Names.Columns[id].Name);
                    if (!lambda) { continue; }
                    auto copy = Ctx.DeepCopyLambda(**lambda);
                    auto value = Ctx.ReplaceNode(TExprNode::TPtr(copy->TailPtr()), copy->Head().Head(), physicalRow);
                    // Match the provider's virtual-column projection, including
                    // declared optionality and numeric coercion.
                    value = Ctx.NewCallable(pos, "StrictCast", {value, ExpandType(pos, *Annotations.Columns[id], Ctx)});
                    const auto iu = Props.InfoUnitRegistry.Add(TInfoUnit(alias, Names.Columns[id].Name));
                    generated.Add(iu, TRboExpression(Ctx.NewLambda(pos, Ctx.NewArguments(pos, {row}), std::move(value)), &Ctx, &Props));
                    result.ColumnMappings[id] = iu;
                }
                result.Op = MakeIntrusive<TOpMap>(result.Op, pos, std::move(generated));
            }
        } else if (const auto* expression = std::get_if<TExpressionSource>(&source.Value)) {
            const auto& annotated = Annotations.Expressions.at(expression->Expression.get());
            Y_ENSURE(annotated.Inputs.empty());
            TUnorderedIUs ius;
            for (const auto id : columns) {
                if (Names.Columns[id].Input) { continue; }
                const auto iu = Props.InfoUnitRegistry.Add(TInfoUnit("", Names.Columns[id].Name));
                ius.Add(iu);
                result.ColumnMappings[id] = iu;
            }
            result.Op = MakeIntrusive<TOpEmptySource>(pos, annotated.Lambda->TailPtr(), std::move(ius));
        } else if (const auto* derived = std::get_if<TDerivedTable>(&source.Value)) {
            result = Reference(*derived->Query);
        } else if (const auto* named = Names.NamedSources.FindPtr(&source)) {
            result = Reference(**named);
        } else {
            result = Reference(*Names.CteSources.at(&source));
        }
        TColumnMappings visible;
        for (const auto id : columns) { visible[id] = Input(id, result.ColumnMappings); }
        result.ColumnMappings = std::move(visible);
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
                auto& input = result.ColumnMappings.at(column);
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

    // Copy an ordered list into fresh per-column IUs, preserving their labels
    // (including generated annotations) and all untouched mappings. Callers own
    // scope restriction and ordering; alias/write deduplication is different.
    TOperatorWithColumnMappings CopyColumns(const TOperatorWithColumnMappings& input,
        const TVector<TColumnId>& columns, TPositionHandle pos)
    {
        auto result = input;
        TMapIUs copies;
        for (const auto column : columns) {
            auto& value = result.ColumnMappings.at(column);
            const auto output = Props.InfoUnitRegistry.AddCopy(value);
            copies.Add(output, MakeColumnAccess(value, pos, &Ctx, &Props));
            value = output;
        }
        result.Op = MakeIntrusive<TOpMap>(result.Op, pos, std::move(copies));
        return result;
    }

    // MIN_BY/MAX_BY reduce a single candidate so that partial aggregation and
    // the final merge use the same representation. Only a missing key makes
    // a candidate absent. A winning payload may itself be NULL.
    TRboExpression MinMaxByCandidate(const TAnnotatedAggregate& aggregate, const TRboExpression& payload,
        const TColumnMappings& columns)
    {
        const auto key = Expression(*aggregate.Key, columns).GetExpressionBody();
        const auto pos = key->Pos();
        const auto* keyType = Annotations.Expressions.at(aggregate.Key).GetType();
        const auto keyKind = keyType->GetKind();
        const auto candidate = [&](TExprNode::TPtr keyValue) {
            // Without the physical peephole MiniKQL can compare only data
            // values. Encode a composite key once, after skipping absent keys.
            if (keyKind != ETypeAnnotationKind::Null && !IsDataOrOptionalOfData(keyType)) {
                keyValue = Ctx.NewCallable(pos, "Ascending", {keyValue});
            }
            return Ctx.NewCallable(pos, "AsStruct", {
                Ctx.NewList(pos, {Ctx.NewAtom(pos, "key"), keyValue}),
                Ctx.NewList(pos, {Ctx.NewAtom(pos, "payload"), payload.GetExpressionBody()})});
        };
        TExprNode::TPtr value;
        if (keyKind == ETypeAnnotationKind::Optional) {
            auto present = Ctx.NewArgument(pos, "key");
            auto pack = Ctx.NewLambda(pos, Ctx.NewArguments(pos, {present}), candidate(present));
            value = Ctx.NewCallable(pos, "Map", {key, pack});
        } else {
            value = candidate(key);
            if (aggregate.OptionalState) {
                // Scalar groups (also the grand total of a ROLLUP) may be empty.
                value = Ctx.NewCallable(pos, "Just", {value});
            }
            if (keyKind == ETypeAnnotationKind::Null) {
                value = Ctx.NewCallable(pos, "EmptyFrom", {value});
            }
        }
        return TRboExpression(std::move(value), &Ctx, &Props);
    }

    // Lower the query's annotated grouping over the input after WHERE.
    // Map aggregate arguments and grouping keys before Aggregate; grouping sets
    // add their column remapping and GROUPING indicators. Post-aggregate copies
    // preserve the row scopes expected by later annotation and optimization.
    // Return mappings for grouping keys, aggregate results and indicators only,
    // so ordinary input columns cannot escape the SQL grouping boundary.
    // If no grouping is annotated, return the input unchanged. The caller's
    // subtree and mappings are never modified; new IUs belong to shared Props.
    TOperatorWithColumnMappings Grouping(const TQuery& query, const TOperatorWithColumnMappings& input) {
        const auto* grouping = Annotations.Groupings.FindPtr(&query);
        if (!grouping) { return input; }
        TOperatorWithColumnMappings plan{input.Op, {}};
        const auto pos = Pos(query.Range);
        TMapIUs definitions;
        TOrderedIUs<> keys;
        TAggregationIUs aggregates;
        TColumnMappings outputs;
        const auto map = [&](TRboExpression expression, TStringBuf label) {
            // Legacy aggregation consumes a projection of keys and arguments.
            // Preserve those column mappings until the shared RBO rules remove copies;
            // expressions above aggregation are typed against that input schema.
            const auto id = expression.IsColumnAccess()
                ? Props.InfoUnitRegistry.AddCopy(*expression.GetRawInputIUs().begin())
                : Props.InfoUnitRegistry.AddGenerated(label);
            definitions.Add(id, std::move(expression));
            return id;
        };
        // FIXME: SQL does not require a specific aggregate key order. For now, match
        // the legacy parser by emitting unnamed keys before aliases, each in source order.
        auto orderedKeys = grouping->Keys;
        std::ranges::sort(orderedKeys, {}, [&](const auto& key) {
            return std::pair{Names.GroupAliases.contains(key.second), key.second->Range.Begin};
        });
        for (const auto& [column, expression] : orderedKeys) {
            const auto id = map(Expression(*expression, input.ColumnMappings), "group_key");
            keys.Append(id); outputs[column] = id;
        }
        for (const auto& aggregate : grouping->Aggregates) {
            auto argument = aggregate.Argument ? Expression(*aggregate.Argument, input.ColumnMappings)
                : TRboExpression(Ctx.NewCallable(pos, "Void", {}), &Ctx, &Props);
            if (aggregate.Key) {
                argument = MinMaxByCandidate(aggregate, argument, input.ColumnMappings);
            }
            const auto input = map(std::move(argument), "aggregate_argument");
            const auto output = Props.InfoUnitRegistry.AddGenerated("aggregate");
            aggregates.Add(output, TOpAggregationTraits{input, aggregate.Function, aggregate.Distinct});
            outputs[aggregate.Output] = output;
        }
        if (!definitions.Keys().Empty()) { plan.Op = MakeIntrusive<TOpMap>(plan.Op, pos, std::move(definitions)); }
        auto aggregate = MakeIntrusive<TOpAggregate>(plan.Op, std::move(aggregates), std::move(keys), EOpPhase::Undefined, false, pos);
        plan.Op = aggregate;
        if (!grouping->Sets.empty()) {
            TVector<TUnorderedIUs> sets;
            for (const auto& set : grouping->Sets) {
                TUnorderedIUs ius;
                for (const auto column : set) { ius.Add(outputs.at(column)); }
                sets.push_back(std::move(ius));
            }
            TMappedIUs<TInfoUnitId> indicators;
            TColumnMappings indicatorOutputs;
            for (const auto& [column, key] : grouping->Indicators) {
                const auto id = Props.InfoUnitRegistry.AddGenerated("grouping_indicator");
                indicators.Add(id, outputs.at(key));
                indicatorOutputs[column] = id;
            }
            TMappedIUs<TInfoUnitId> columns;
            for (auto& [column, id] : outputs) {
                Y_UNUSED(column);
                const auto output = Props.InfoUnitRegistry.AddCopy(id);
                columns.Add(output, id); id = output;
            }
            plan.Op = MakeIntrusive<TOpGroupingSets>(aggregate, std::move(sets), std::move(columns), pos, std::move(indicators));
            for (const auto& [column, key] : grouping->Indicators) { Y_UNUSED(key); outputs[column] = indicatorOutputs.at(column); }
        } else if (!grouping->Indicators.empty()) {
            TMapIUs constants;
            for (const auto& [column, key] : grouping->Indicators) {
                Y_UNUSED(key);
                const auto id = Props.InfoUnitRegistry.AddGenerated("grouping_indicator");
                constants.Add(id, MakeConstant("Uint64", "0", pos, &Ctx)); outputs[column] = id;
            }
            plan.Op = MakeIntrusive<TOpMap>(plan.Op, pos, std::move(constants));
        }
        // Project after grouping-set remapping, before HAVING and window expressions.
        // Member propagates an absent winner without nesting an optional payload.
        TMapIUs payloads;
        for (const auto& item : grouping->Aggregates) {
            if (!item.Key) { continue; }
            auto& output = outputs.at(item.Output);
            auto winner = MakeColumnAccess(output, pos, &Ctx, &Props).GetExpressionBody();
            output = Props.InfoUnitRegistry.AddGenerated("aggregate_payload");
            payloads.Add(output, TRboExpression(Ctx.NewCallable(pos, "Member", {winner, Ctx.NewAtom(pos, "payload")}), &Ctx, &Props));
        }
        if (!payloads.Keys().Empty()) { plan.Op = MakeIntrusive<TOpMap>(plan.Op, pos, std::move(payloads)); }
        plan.ColumnMappings = std::move(outputs);
        const auto* windows = Annotations.Windows.FindPtr(&query);
        if (!grouping->Aggregates.empty() && (!windows || windows->empty())) {
            // SQL v1's post-aggregate projection passes group keys through a
            // new row scope before the final SELECT projection. Window queries
            // build this scope together with their argument projection below.
            TVector<TColumnId> columns;
            for (const auto& [column, expression] : grouping->Keys) { Y_UNUSED(expression); columns.push_back(column); }
            for (const auto& [column, key] : grouping->Indicators) { Y_UNUSED(key); columns.push_back(column); }
            if (!columns.empty()) { plan = CopyColumns(plan, columns, pos); }
        }
        TVector<TColumnId> groupedColumns;
        for (const auto& [column, expression] : grouping->Keys) { Y_UNUSED(expression); groupedColumns.push_back(column); }
        for (const auto& aggregate : grouping->Aggregates) { groupedColumns.push_back(aggregate.Output); }
        for (const auto& [column, key] : grouping->Indicators) { Y_UNUSED(key); groupedColumns.push_back(column); }
        AssertOutputScope(plan.ColumnMappings, groupedColumns);
        return plan;
    }

    // Lower annotated windows over the result of HAVING. Group functions by
    // window specification and prepare partition keys, ordering, arguments and
    // frames against the same input column mappings, before adding any Window nodes.
    // A common map supplies computed arguments and post-grouping copies below
    // all windows. Aggregate-only SELECT expressions may also be materialized
    // there and recorded for reuse by the final projection.
    // Return the extended column mappings and projection cache, preserving the
    // caller's input. With no annotated windows, return that input unchanged.
    // Unsupported dynamic frame bounds request fallback during preparation.
    TProjectionResult Windows(const TQuery& query, const TProjectionResult& input) {
        const auto* windows = Annotations.Windows.FindPtr(&query);
        if (!windows) { return input; }
        auto result = input;
        auto& plan = result.Operator;
        auto& materializedProjections = result.MaterializedProjections;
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
        const auto& inputMappings = input.Operator.ColumnMappings;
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
                const auto input = inputMappings.at(column);
                auto [it, inserted] = groupedInputs.emplace(input, TInfoUnitId{});
                if (inserted) {
                    it->second = Props.InfoUnitRegistry.AddCopy(input);
                    definitions.Add(it->second, MakeColumnAccess(input, Pos(query.Range), &Ctx, &Props));
                }
                plan.ColumnMappings[column] = it->second;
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
                        // binding on later Replicate outputs.
                        const auto copy = Props.InfoUnitRegistry.AddCopy(input);
                        definitions.Add(copy, std::move(expression));
                        groupedInputs[input] = copy;
                        for (const auto& [column, original] : inputMappings) {
                            if (original == input) { plan.ColumnMappings[column] = copy; }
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
            for (const auto& key : specification.PartitionBy) { partitions.Append(map(Expression(*key.Expression, inputMappings))); }
            for (const auto& key : specification.OrderBy) {
                ordering.Append(map(Expression(*key.Expression, inputMappings)), TSortOrder{key.Direction != ESortDirection::Descending, true});
            }
            TWindowIUs functions;
            for (const auto* window : groups.at(specificationPtr)) {
                TOpWindowFunc function;
                function.Function = window->Function;
                function.Kind = window->Native ? EWindowFuncKind::Native : EWindowFuncKind::Aggregate;
                if (!window->Native) {
                    function.Arguments.Append(map(window->Argument ? Expression(*window->Argument, inputMappings)
                        : TRboExpression(Ctx.NewCallable(pos, "Void", {}), &Ctx, &Props)));
                }
                const auto id = Props.InfoUnitRegistry.AddGenerated("window_result");
                functions.Add(id, std::move(function));
                plan.ColumnMappings[window->Output] = id;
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
                if (usesAggregate && !usesWindow && !materializedProjections.contains(projection.Expression.get())) {
                    const auto id = Props.InfoUnitRegistry.AddGenerated("aggregate_projection");
                    definitions.Add(id, Expression(*projection.Expression, inputMappings));
                    materializedProjections[projection.Expression.get()] = id;
                }
            }
        }
        // Every window argument is evaluated against the common input row.
        // Keep this projection below all windows, including windows that the
        // shared optimizer later expands into aggregates and Replicate outputs.
        if (!definitions.Keys().Empty()) {
            plan.Op = MakeIntrusive<TOpMap>(plan.Op, Pos(query.Range), std::move(definitions));
        }
        for (auto& window : prepared) {
            plan.Op = MakeIntrusive<TOpWindow>(plan.Op, window.Pos, std::move(window.Functions),
                std::move(window.Partitions), std::move(window.Ordering), window.Frame);
        }
        return result;
    }

    // Apply this query's LIMIT/OFFSET after any required sorting. Count lowers
    // both expressions; OFFSET alone uses the maximum Uint64 as its limit.
    // OrderedInput records whether the query specifies ORDER BY. Row selection
    // changes neither column identities nor their mappings, so only an operator
    // is returned. With neither clause, return the original input operator.
    TIntrusivePtr<IOperator> Limit(const TQuery& query, const TIntrusivePtr<IOperator>& input) {
        if (!query.Limit && !query.Offset) { return input; }
        const auto pos = Pos(query.Range);
        auto count = query.Limit ? Count(*query.Limit) : MakeConstant("Uint64", "18446744073709551615", pos, &Ctx);
        std::optional<TRboExpression> offset;
        if (query.Offset) { offset = Count(*query.Offset); }
        auto limit = MakeIntrusive<TOpLimit>(input, pos, TPhysicalOpProps{}, count, std::move(offset), EOpPhase::Undefined);
        const auto* select = std::get_if<TSelect>(&query.Body);
        limit->OrderedInput = !query.OrderBy.empty() || (select && !select->OrderBy.empty());
        return limit;
    }

    // Grouped DISTINCT can export the projection keys directly. Other DISTINCT
    // plans export a fresh result IU for each legacy "distinct" aggregation.
    TOperatorWithColumnMappings Distinct(const TVector<TColumnId>& outputIds, TPositionHandle pos,
        const TOperatorWithColumnMappings& input, bool keysOnly = false)
    {
        AssertOutputScope(input.ColumnMappings, outputIds);
        TOperatorWithColumnMappings result{input.Op, {}};
        TOrderedIUs<> keys;
        TAggregationIUs aggregates;
        for (const auto column : outputIds) {
            const auto value = input.ColumnMappings.at(column);
            keys.Append(value);
            if (keysOnly) {
                result.ColumnMappings[column] = value;
                continue;
            }
            const auto output = Props.InfoUnitRegistry.Add(TInfoUnit("", Names.Columns[column].Name));
            aggregates.Add(output, TOpAggregationTraits{value, "distinct"});
            result.ColumnMappings[column] = output;
        }
        result.Op = MakeIntrusive<TOpAggregate>(result.Op, std::move(aggregates), std::move(keys), EOpPhase::Undefined, !keysOnly, pos);
        return result;
    }

    bool IsVectorSortKey(const TExpression& key) const {
        // Resolve an ORDER BY alias to its projection before checking the metric.
        const auto* column = Names.ColumnReferences.FindPtr(&key);
        const auto* expression = column ? Names.Columns[*column].Expression : &key;
        const auto* annotated = Annotations.Expressions.FindPtr(expression);
        return annotated && FindNode(annotated->Lambda, IsVectorSearchMetric);
    }

    // Lower ORDER BY expressions in the supplied scope, which can still contain
    // unprojected inputs retained by Query. Direct column keys reuse their IUs;
    // computed keys get hidden definitions in a map immediately below Sort.
    // Preserve SQL v1's nulls-first ordering in both directions. Existing column
    // mappings remain valid and generated keys are not exposed through them,
    // so return only the new operator, or input.Op for an empty ORDER BY.
    TIntrusivePtr<IOperator> Sort(const TVector<TSortSpecification>& orderBy, TPositionHandle pos,
        const TOperatorWithColumnMappings& input, bool hasLimit)
    {
        auto op = input.Op;
        if (!orderBy.empty()) {
            // Simple column keys reuse existing IUs; computed keys need hidden Map
            // definitions. These generated columns participate in sorting but never
            // appear in the query's externally visible output binding map.
            TMapIUs sortDefinitions;
            TSortIUs keys;
            for (const auto& sort : orderBy) {
                if (hasLimit && IsVectorSortKey(*sort.Expression) && HasRowTable()) {
                    Unsupported(sort.Expression->Range, "vector search on row tables");
                }
                auto expression = Expression(*sort.Expression, input.ColumnMappings);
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
                op = MakeIntrusive<TOpMap>(std::move(op), pos, std::move(sortDefinitions));
            }
            op = MakeIntrusive<TOpSort>(std::move(op), pos, std::move(keys));
        }
        return op;
    }

    // Lower both branches in the same outer capture scope and align their
    // columns using resolved SetInputs, including annotated type conversions.
    // UNION creates UnionAll with fresh output IUs; INTERSECT/EXCEPT use left
    // semi/only joins and expose the left values. Nullable comparison keys use
    // StablePickle so set equality treats NULLs as matching values.
    // DISTINCT adds duplicate elimination; INTERSECT/EXCEPT ALL request fallback
    // because these joins cannot preserve their required multiplicities.
    // Apply this query's ordering and count clauses, then return mappings for
    // its output IDs. orderedResult has the same ordering contract as Query.
    TOperatorWithColumnMappings SetOperation(const TQuery& query, const TSetOperation& set, const TColumnMappings& outer, bool orderedResult) {
        if (set.Op != ESetOperation::Union && set.Quantifier == ESetQuantifier::All) {
            Unsupported(query.Range, "INTERSECT/EXCEPT ALL multiplicities");
        }
        auto left = Query(*set.Left, outer), right = Query(*set.Right, outer);
        const auto& outputIds = Names.QueryOutputs.at(&query);
        const auto& [leftIds, rightIds] = Names.SetInputs.at(&query);
        const auto pos = Pos(query.Range);
        // Both operands must expose the common type computed by the existing
        // YQL annotator, including optionality and numeric widening.
        // Build conversion definitions and return updated column mappings for one
        // branch without changing the caller's result. The right comparison
        // branch can retain compatible integer widths as described below.
        const auto widen = [&](const TOperatorWithColumnMappings& input, const TVector<TColumnId>& ids, bool rightBranch) {
            auto plan = input;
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
                definitions.Add(id, AnnotatedExpression(rightBranch ? conversions.second : conversions.first, query.Range, plan.ColumnMappings));
                plan.ColumnMappings[ids[i]] = id;
            }
            if (!definitions.Keys().Empty()) { plan.Op = MakeIntrusive<TOpMap>(plan.Op, pos, std::move(definitions)); }
            return plan;
        };
        left = widen(left, leftIds, false);
        right = widen(right, rightIds, true);
        TOperatorWithColumnMappings result;
        if (set.Op == ESetOperation::Union) {
            TUnionAllIUs columns(TUnionInputPolicy{2});
            TVector<size_t> fieldOrder;
            for (size_t i = 0; i < outputIds.size(); ++i) { fieldOrder.push_back(i); }
            // Set operators export a struct, whose physical fields are sorted
            // by name. SQL presentation order remains in the output column mappings.
            std::stable_sort(fieldOrder.begin(), fieldOrder.end(), [&](auto a, auto b) {
                return Names.Columns[outputIds[a]].Name < Names.Columns[outputIds[b]].Name;
            });
            for (const auto i : fieldOrder) {
                const auto id = Props.InfoUnitRegistry.Add(TInfoUnit("", Names.Columns[outputIds[i]].Name));
                TUnionInputRow row; row.Inputs = {left.ColumnMappings.at(leftIds[i]), right.ColumnMappings.at(rightIds[i])};
                columns.Add(id, std::move(row)); result.ColumnMappings[outputIds[i]] = id;
            }
            result.Op = MakeIntrusive<TOpUnionAll>(left.Op, right.Op, pos, std::move(columns));
        } else {
            TMapIUs leftPickles, rightPickles;
            TJoinIUs keys;
            for (size_t i = 0; i < outputIds.size(); ++i) {
                auto a = left.ColumnMappings.at(leftIds[i]), b = right.ColumnMappings.at(rightIds[i]);
                result.ColumnMappings[outputIds[i]] = a;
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
            // SQL positions remain in outputIds and ColumnMappings; struct type
            // annotation does not preserve projection order.
            auto distinctColumns = outputIds;
            std::stable_sort(distinctColumns.begin(), distinctColumns.end(), [&](auto a, auto b) {
                return Names.Columns[a].Name < Names.Columns[b].Name;
            });
            result = Distinct(distinctColumns, pos, result);
        }
        if (orderedResult || query.Limit || query.Offset) { result.Op = Sort(query.OrderBy, pos, result, bool(query.Limit)); }
        result.Op = Limit(query, result.Op);
        AssertOutputScope(result.ColumnMappings, outputIds);
        return result;
    }

    // Produce the scalar value for one column of a resolved star expansion.
    // Usually this is a direct IU access. When name resolution recorded several
    // alternatives for a merged join key, coalesce their values in the recorded
    // order so an outer join's surviving side can supply the result.
    // This allocates no output IU and leaves naming/materialization to the caller.
    TRboExpression StarColumn(const TExpression& star, TColumnId column, TPositionHandle pos, const TColumnMappings& columnMappings) {
        // Star expansion can reference a PG column without lowering a scalar expression.
        if (const auto type = Annotations.Columns[column]; type && RemoveOptionalType(type)->GetKind() == ETypeAnnotationKind::Pg) {
            Unsupported(star.Range, "PG columns");
        }
        const auto* coalesces = Names.StarCoalesces.FindPtr(&star);
        if (const auto* inputs = coalesces ? coalesces->FindPtr(column) : nullptr) {
            TExprNode::TListType arguments;
            for (const auto input : *inputs) {
                arguments.push_back(MakeColumnAccess(columnMappings.at(input), pos, &Ctx, &Props).GetExpressionBody());
            }
            return TRboExpression(Ctx.NewCallable(pos, "Coalesce", std::move(arguments)), &Ctx, &Props);
        }
        return MakeColumnAccess(columnMappings.at(column), pos, &Ctx, &Props);
    }

    // Filter grouped rows before window evaluation. HAVING can refer to SELECT
    // aliases, including aliases captured by a subquery, so first discover the
    // required columns and materialize their definitions in a map below Filter.
    // Extend the returned column mappings with these aliases and record materialized
    // non-star expressions for reuse by Windows and the final SELECT map.
    // Other SELECT expressions remain deferred. With no HAVING, return the
    // input operator/mappings and an empty projection cache; never mutate input.
    TProjectionResult Having(const TQuery& query, const TOperatorWithColumnMappings& input) {
        TProjectionResult result{input, {}};
        const auto& select = std::get<TSelect>(query.Body);
        if (!select.Having) { return result; }
        auto& plan = result.Operator;
        auto& materializedProjections = result.MaterializedProjections;
        // HAVING sees SELECT aliases, but windows must consume only surviving
        // groups. Materialize just the aliases needed by the predicate (including
        // subquery captures), and reuse them in the final SELECT projection.
        THashSet<TColumnId> required;
        const auto require = [&](const auto& self, TColumnId column) -> void {
            if (plan.ColumnMappings.contains(column) || !required.insert(column).second) { return; }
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
            plan.ColumnMappings[column] = id;
            return id;
        };
        for (const auto& projection : select.Columns) {
            if (const auto* star = Names.Stars.FindPtr(projection.Expression.get())) {
                for (const auto input : *star) {
                    const auto column = outputIds.at(index++);
                    if (required.contains(column)) { add(column, StarColumn(*projection.Expression, input, pos, plan.ColumnMappings)); }
                }
            } else {
                const auto column = outputIds.at(index++);
                if (required.contains(column)) {
                    materializedProjections[projection.Expression.get()] = add(column, Expression(*projection.Expression, plan.ColumnMappings));
                }
            }
        }
        if (!definitions.Keys().Empty()) { plan.Op = MakeIntrusive<TOpMap>(plan.Op, pos, std::move(definitions)); }
        plan.Op = MakeIntrusive<TOpFilter>(plan.Op, pos, Predicate(*select.Having, plan.ColumnMappings));
        return result;
    }

    struct TSelectProjectionResult {
        TOperatorWithColumnMappings Operator;
        // Kept separately from the extended scope needed by ORDER BY.
        TColumnMappings VisibleOutputs;
    };

    TSelectProjectionResult SelectProjection(const TQuery& query, const TProjectionResult& input) {
        const auto& select = std::get<TSelect>(query.Body);
        const auto pos = Pos(query.Range);
        auto plan = input.Operator;
        const auto& materializedProjections = input.MaterializedProjections;
        TMapIUs definitions;
        TColumnMappings outputs;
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
        for (const auto& projection : select.Columns) {
            if (const auto* star = Names.Stars.FindPtr(projection.Expression.get())) {
                for (const auto id : *star) {
                    add(StarColumn(*projection.Expression, id, pos, plan.ColumnMappings));
                }
            } else if (const auto* input = materializedProjections.FindPtr(projection.Expression.get())) {
                add(MakeColumnAccess(*input, pos, &Ctx, &Props));
            } else {
                add(Expression(*projection.Expression, plan.ColumnMappings));
            }
        }
        Y_ENSURE(index == outputIds.size());
        // SQL projects hidden sort inputs alongside visible columns. Bind sort
        // expressions to that scope so later map fusion invalidates annotations
        // in the same way as for a legacy imported projection.
        THashSet<TColumnId> hiddenSortInputs;
        for (const auto& sort : select.OrderBy) {
            for (const auto column : Annotations.Expressions.at(sort.Expression.get()).Inputs) {
                if (outputs.contains(column) || !hiddenSortInputs.insert(column).second) { continue; }
                const auto* input = plan.ColumnMappings.FindPtr(column);
                if (!input) { continue; } // A subquery result is imported at its use.
                auto [it, inserted] = projectedInputs.emplace(*input, TInfoUnitId{});
                if (inserted) {
                    it->second = Props.InfoUnitRegistry.AddCopy(*input);
                    definitions.Add(it->second, MakeColumnAccess(*input, pos, &Ctx, &Props));
                }
                plan.ColumnMappings[column] = it->second;
            }
        }
        plan.Op = MakeIntrusive<TOpMap>(std::move(plan.Op), pos, std::move(definitions));
        // Map keeps input IUs alive as well as defining outputs. ORDER BY may use
        // an unprojected input column; discard those column mappings only at a boundary
        // that removes them semantically, such as DISTINCT or the final result.
        for (const auto& [column, id] : outputs) { plan.ColumnMappings[column] = id; }
        AssertOutputScope(outputs, outputIds);
        return {std::move(plan), std::move(outputs)};
    }

    // Lower one query into an operator subtree and its visible output mappings;
    // dispatch set-operation bodies to SetOperation. SELECT follows SQL order:
    // source, WHERE, grouping, HAVING, windows, projection, DISTINCT, sort/count.
    // A source-free SELECT starts from EmptySource's singleton row. Correlated
    // queries bind annotated captures from outer through AddDependencies, giving
    // them local IU identities in the same registry as their enclosing plan.
    // Keep hidden sort inputs available through projection, then return only
    // Names.QueryOutputs column mappings. orderedResult retains explicit ORDER BY;
    // otherwise retain sorting only when this query's LIMIT/OFFSET needs it.
    // No root or separate PlanProps is created here, allowing nested and shared
    // queries to compose before Run/RunWrite finalizes the complete plan.
    TOperatorWithColumnMappings Query(const TQuery& query, const TColumnMappings& outer = {}, bool orderedResult = false) {
        const auto* select = std::get_if<TSelect>(&query.Body);
        if (!select) { return SetOperation(query, std::get<TSetOperation>(query.Body), outer, orderedResult); }
        if (select->AssumeOrderBy) { Unsupported(query.Range, "ASSUME ORDER BY"); }
        const auto pos = Pos(query.Range);
        auto plan = select->From ? Source(*select->From)
            : TOperatorWithColumnMappings{MakeIntrusive<TOpEmptySource>(pos), {}};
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
                plan.ColumnMappings[column] = local;
            }
            plan.Op = MakeIntrusive<TOpAddDependencies>(plan.Op, pos, std::move(dependencies));
        }
        if (select->Where) {
            plan.Op = MakeIntrusive<TOpFilter>(std::move(plan.Op), pos, Predicate(*select->Where, plan.ColumnMappings));
        }
        plan = Grouping(query, plan);
        auto projection = SelectProjection(query, Windows(query, Having(query, plan)));
        plan = std::move(projection.Operator);
        auto outputs = std::move(projection.VisibleOutputs);
        const auto& outputIds = Names.QueryOutputs.at(&query);
        if (select->Quantifier == ESetQuantifier::Distinct) {
            // Match the legacy importer's hash keys for the evaluated GROUP BY projection.
            const auto* grouping = Annotations.Groupings.FindPtr(&query);
            const bool keysOnly = !outputIds.empty() && grouping && !grouping->Keys.empty() && grouping->Sets.empty()
                && std::all_of(outputIds.begin(), outputIds.end(), [&](TColumnId column) {
                    return IsDataOrOptionalOfData(Annotations.Columns[column]);
                });
            plan.ColumnMappings = std::move(outputs);
            plan = Distinct(outputIds, pos, plan, keysOnly);
            // SELECT DISTINCT exports a projection over the distinct aggregate.
            // Keep this row boundary for subsequent set-operand conversions.
            plan = CopyColumns(plan, outputIds, pos);
            outputs = plan.ColumnMappings;
        }
        // A subquery's order is not an output contract. Retain it only when
        // it determines which rows the same query's LIMIT/OFFSET selects.
        if (orderedResult || query.Limit || query.Offset) { plan.Op = Sort(select->OrderBy, pos, plan, bool(query.Limit)); }
        plan.Op = Limit(query, plan.Op);
        plan.ColumnMappings = std::move(outputs);
        AssertOutputScope(plan.ColumnMappings, outputIds);
        return plan;
    }

    const TScriptAST& Script;
    const TResolvedNames& Names;
    const TAnnotatedAst& Annotations;
    TExprContext& Ctx;
    const TRboTableLookup& Tables;
    TCompileTrace* const Trace;
    TPlanProps Props;
    THashMap<const TSource*, TVector<TColumnId>> SourceColumns;
    TProducerSharing Sharing;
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
