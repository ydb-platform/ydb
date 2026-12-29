#include "kqp_rbo_rule_trace.h"

#include "kqp_rbo_trace.h"
#include "../explain/kqp_explain_format.h"
#include "kqp_rbo_yql_ast_trace.h"

#include <library/cpp/string_utils/base64/base64.h>
#include <util/generic/guid.h>
#include <util/stream/format.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <yql/essentials/ast/yql_ast_escaping.h>

#include <algorithm>
#include <optional>
#include <string>

namespace NKikimr::NKqp {

namespace {

constexpr ui32 HtmlPlanOpts =
    EPrintPlanOptions::PrintFullMetadata |
    EPrintPlanOptions::PrintBasicStatistics;

std::string ToStdString(TStringBuf value) {
    return std::string(value.data(), value.size());
}

// A rewrite can change the output ID set even on a surviving operator.
// Refresh that structural schema for definition links. Read optional analysis
// from the optimizer, without requesting extra statistics or liveness passes.
void PreparePlanTrace(TOpRoot& root, TRBOContext& ctx, TStringBuf stageName, bool rewritten) {
    if (ctx.TraceLog.ForceTypes()) {
        ComputeRequiredProps(root, ERuleProperties::RequireTypes, ctx, TStringBuilder() << stageName << " trace types");
    } else if (rewritten) {
        root.RecomputeOutputIUsSubtree();
    }
}

void SubmitAstTile(TRBOContext& ctx, const std::string& title, const NYql::TExprNode::TPtr& ast, std::string series = "Logical AST") {
    if (ast && ctx.NeedToLog()) {
        auto tile = NYqlAstTrace::ExprTile(ctx.ExprCtx, title, *ast);
        tile.series = std::move(series);
        ctx.TraceLog.Submit(std::move(tile));
    }
}

optimizer_trace::Tile BuildPlanTile(optimizer_trace::Tile tile, TOpRoot& root, TRBOContext& ctx, bool enrichRule) {
    const auto& registry = root.PlanProps.InfoUnitRegistry;
    // Query literals may contain ordinary spellings such as "%5[x]". Only
    // tokens minted by this synchronous formatter become references.
    // EXPLAIN bounds long predicates by byte count before the writer resolves
    // names. Keep both the nonce and the row index fixed-width so the same
    // predicate cannot gain or lose terms between snapshots.
    const auto nonce = TGUID::Create();
    const TStringBuf bytes(reinterpret_cast<const char*>(nonce.dw), sizeof(nonce.dw));
    const TString prefix = "%rbo" + Base64EncodeUrlNoPadding(bytes) + "_";
    auto state = ctx.TraceLog.BuildState(registry);
    state.Bindings->prefix = ToStdString(prefix);
    // Keep speculative space bounded for a small subplan of a large registry.
    const auto columns = std::min<size_t>(registry.Size(), 512);
    state.Bindings->rows.reserve(columns);
    state.Bindings->descriptions.reserve(columns);
    TInfoUnitRegistry::TTraceNameScope names(registry, [&](TInfoUnitId id, bool quotedAtom) {
        return state.BindName(id, quotedAtom).Token;
    });
    auto tree = BuildPlanNodeFromRoot(root, ctx.ExprCtx, HtmlPlanOpts, state,
        ctx.KqpCtx.Config->GetEnableCompilerOptimizations());
    // A rule can switch the entire query to row execution without replacing
    // any operator. Attach that decision once to the plan's result.
    tree.fields.emplace_back("BlockEngine", ToStdString(ToString(ctx.TypeCtx.BlockEngineMode)));
    tile.body = std::move(tree);
    AddPlanWidgets(tile, root, state);
    if (enrichRule) ctx.TraceLog.ApplyPostBuildEnrichers(tile, state);
    state.FinishSymbols();
    tile.bindings = std::move(state.Bindings);
    return tile;
}

} // anonymous namespace

const TTraceBuildState::TName& TTraceBuildState::BindName(TInfoUnitId id, bool quotedAtom) {
    if (quotedAtom) {
        if (auto it = QuotedNames.find(id); it != QuotedNames.end()) return it->second;
    } else if (auto it = Names.find(id); it != Names.end()) {
        return it->second.Name;
    }
    auto add = [&](std::array<std::string, 3> row) -> TName {
        const size_t slot = Bindings->rows.size();
        Bindings->rows.push_back(std::move(row));
        Bindings->descriptions.emplace_back();
        return {slot, TStringBuilder() << Bindings->prefix << LeftPad(slot, 6, '0') << ';'};
    };
    if (!quotedAtom) {
        auto name = add({ToStdString(Registry.GetPlainDebugName(id)), "%" + std::to_string(id),
                         ToStdString(NExplain::FormatDisplayColumn(Registry, id))});
        return Names.emplace(id, TBinding{.Name = std::move(name)}).first->second.Name;
    }
    // PrintRBOExpression wraps the token in an arbitrary-content YQL
    // atom. Store the exact contents between those quotes for each mode.
    auto name = BindName(id);
    auto escaped = Bindings->rows[name.Slot];
    for (auto& spelling : escaped) {
        TStringStream stream;
        NYql::EscapeArbitraryAtom(TStringBuf(spelling), '"', &stream);
        const auto& atom = stream.Str();
        spelling.assign(atom.data() + 1, atom.size() - 2);
    }
    if (escaped != Bindings->rows[name.Slot]) name = add(std::move(escaped));
    return QuotedNames.emplace(id, std::move(name)).first->second;
}

void TTraceBuildState::Define(TInfoUnitId id, const std::string& node, std::string type) {
    auto& binding = Names.at(id);
    if (!binding.Definition.empty() && binding.Definition != node) {
        // Copies of a subplan can have distinct producers for one IU.
        // Leave the entry searchable, without an arbitrary jump target.
        binding.Ambiguous = true;
    } else {
        binding.Definition = node;
        binding.Type = std::move(type);
    }
}

void TTraceBuildState::FinishSymbols() {
    if (Names.empty()) return;
    auto& symbols = Bindings->symbols.emplace();
    symbols.title = "Columns";
    symbols.headers = {"ID", "Name", "Type"};
    std::vector<TInfoUnitId> ids;
    ids.reserve(Names.size());
    for (const auto& entry : Names) ids.push_back(entry.first);
    std::sort(ids.begin(), ids.end());
    symbols.rows.reserve(ids.size());
    for (auto id : ids) {
        auto& binding = Names.at(id);
        if (binding.Ambiguous) {
            symbols.rows.push_back({binding.Name.Slot, {}, {}});
        } else {
            symbols.rows.push_back({binding.Name.Slot, std::move(binding.Definition), std::move(binding.Type)});
        }
    }
}

TRuleTraceAttempt::TRuleTraceAttempt(TRBOContext& ctx, TStringBuf ruleName)
    : Ctx(ctx)
{
    if (Ctx.NeedToLog()) {
        Tile = optimizer_trace::Tile::text(ToStdString(ruleName), {});
        Ctx.TraceLog.SetCurrentRuleTile(&*Tile);
    }
}

TRuleTraceAttempt::~TRuleTraceAttempt() {
    if (Tile) {
        Ctx.TraceLog.SetCurrentRuleTile(nullptr);
        Ctx.TraceLog.ClearPostBuildEnrichers();
    }
}

void TRuleTraceAttempt::Submit(TOpRoot& root, TStringBuf stageName, bool applied) {
    if (!Tile || (!applied && (!Tile->info || Tile->info->tabs.empty()))) return;
    Ctx.TraceLog.SetCurrentRuleTile(nullptr);
    PreparePlanTrace(root, Ctx, stageName, applied);
    Ctx.TraceLog.SubmitPlan(BuildPlanTile(std::move(*Tile), root, Ctx, true));
}

void SubmitQueryInputTrace(TRBOContext& ctx, const NYql::TExprNode::TPtr& input) {
    if (!ctx.NeedToLog()) {
        return;
    }

    ctx.TraceLog.SetStage("Plan input");
    if (const auto& queryText = ctx.TraceLog.QueryText()) {
        ctx.TraceLog.Submit(optimizer_trace::Tile::text(
            "Query text", *queryText, std::nullopt, optimizer_trace::TextLanguage::Sql));
    }
    SubmitAstTile(ctx, "AST before RewriteSelect", ctx.KqpCtx.RboTraceAstBeforeRewriteSelect);
    const auto& rewritten = ctx.KqpCtx.RboTraceAstAfterRewriteSelect;
    SubmitAstTile(ctx, "AST after RewriteSelect", rewritten);
    if (input != rewritten) {
        SubmitAstTile(ctx, "AST entering RBO", input);
    }
}

void SubmitFinalQueryTrace(TRBOContext& ctx, const NYql::TExprNode::TPtr& output) {
    if (ctx.NeedToLog()) {
        ctx.TraceLog.SetStage("Physical AST generation");
        SubmitAstTile(ctx, "Final physical query", output, NYqlAstTrace::PhysicalSeries);
    }
}

void SubmitInitialPlanTrace(TOpRoot& root, TRBOContext& ctx, size_t rootIndex) {
    if (!ctx.NeedToLog()) {
        return;
    }
    ctx.TraceLog.SetStage("Plan input");
    PreparePlanTrace(root, ctx, "Plan input", false);

    auto tile = optimizer_trace::Tile::tree("Original plan", {});
    ctx.TraceLog.StartPlan(rootIndex);
    ctx.TraceLog.SubmitPlan(BuildPlanTile(std::move(tile), root, ctx, false));
}

void SubmitGlobalStageTrace(TOpRoot& root, TRBOContext& ctx, const IRBOStage& stage) {
    // Rule-based passes report each applied rule. Whole-plan passes such as
    // stage assignment have no individual rules and used to be invisible.
    if (!ctx.NeedToLog() || dynamic_cast<const TRuleBasedStage*>(&stage)) return;
    PreparePlanTrace(root, ctx, stage.StageName, true);
    auto tile = optimizer_trace::Tile::tree(ToStdString(stage.StageName), {});
    ctx.TraceLog.SetStage(root.PlanProps.StageGraph.Stages().empty() ? "Global rewrites" : "Physical planning");
    ctx.TraceLog.SubmitPlan(BuildPlanTile(std::move(tile), root, ctx, false), /*onlyIfChanged=*/true);
}

void SubmitFinalPlanTrace(TOpRoot& root, TRBOContext& ctx) {
    if (!ctx.NeedToLog()) return;
    // The optimizer has now recomputed statistics and finalized the output
    // names. Keep this checkpoint even if the last pass only changed estimates.
    ctx.TraceLog.SetStage("Physical planning");
    auto tile = optimizer_trace::Tile::tree("Final RBO plan", {});
    ctx.TraceLog.SubmitPlan(BuildPlanTile(std::move(tile), root, ctx, false));
}

} // namespace NKikimr::NKqp
