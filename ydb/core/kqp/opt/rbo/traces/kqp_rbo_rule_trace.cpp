#include "kqp_rbo_rule_trace.h"

#include "kqp_rbo_trace.h"
#include "../explain/kqp_explain_format.h"
#include "kqp_rbo_yql_ast_trace.h"

#include <library/cpp/string_utils/base64/base64.h>
#include <util/generic/guid.h>
#include <util/stream/format.h>
#include <util/string/builder.h>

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

// Only the explicitly requested diagnostic mode may run extra analysis.
void PreparePlanTrace(TOpRoot& root, TRBOContext& ctx, TStringBuf stageName) {
    if (ctx.TraceLog.ForceTypes()) {
        ComputeRequiredProps(root, ERuleProperties::RequireTypes, ctx, TStringBuilder() << stageName << " trace types");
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

const TTraceBuildState::TName& TTraceBuildState::BindName(TInfoUnitId id) {
    auto [it, inserted] = Names.try_emplace(id);
    if (inserted) {
        const size_t slot = Bindings->rows.size();
        Bindings->rows.push_back({ToStdString(Registry.GetDebugName(id)), "%" + std::to_string(id),
                                  ToStdString(NExplain::FormatColumn(Registry, id))});
        Bindings->descriptions.emplace_back();
        it->second.Name = {slot, TStringBuilder() << Bindings->prefix << LeftPad(slot, 6, '0') << ';'};
    }
    return it->second.Name;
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
    PreparePlanTrace(root, Ctx, stageName);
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
    PreparePlanTrace(root, ctx, "Plan input");

    auto tile = optimizer_trace::Tile::tree("Original plan", {});
    ctx.TraceLog.StartPlan(rootIndex);
    ctx.TraceLog.SubmitPlan(BuildPlanTile(std::move(tile), root, ctx, false));
}

void SubmitGlobalStageTrace(TOpRoot& root, TRBOContext& ctx, const IRBOStage& stage) {
    // Rule-based passes report each applied rule. Whole-plan passes such as
    // stage assignment have no individual rules and used to be invisible.
    if (!ctx.NeedToLog() || dynamic_cast<const TRuleBasedStage*>(&stage)) return;
    PreparePlanTrace(root, ctx, stage.StageName);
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
