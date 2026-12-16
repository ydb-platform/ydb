#include "kqp_expr_lowering.h"
#include "kqp_new_parser.h"

#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/core/sql_types/normalize_name.h>
#include <yql/essentials/core/sql_types/simple_types.h>
#include <yql/essentials/public/udf/udf_data_type.h>
#include <yql/essentials/minikql/mkql_type_ops.h>

#include <util/stream/str.h>
#include <util/charset/utf8.h>
#include <util/generic/hash_set.h>
#include <util/generic/scope.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/subst.h>

#include <algorithm>
#include <limits>
#include <type_traits>

namespace NKikimr::NKqp::NNewYql {
namespace {

using namespace NYql;
using TNode = TExprNode::TPtr;

struct TLoweringError {};

// Translate scalar syntax into the existing YQL callable vocabulary. This
// class deliberately leaves coercions and result typing to the shared type
// annotator; unsupported SQL semantics must never be guessed from a name.
class TLowerer {
public:
    TLowerer(const TScriptAST& script, const TExpressionBindings& bindings, TExprContext& ctx,
        const TExpressionLoweringSettings& settings)
        : Script(script), Bindings(bindings), Ctx(ctx), Settings(settings)
    {}

    TNode TypeExpression(const TTypeSyntax& type) { return Type(type); }

    TNode Expression(const TExpression& expression) {
        const auto pos = Pos(expression.Range);
        if (const auto* replacement = Bindings.Expressions.FindPtr(&expression)) { return *replacement; }
        if (Bindings.ResolveExpression) {
            if (auto replacement = Bindings.ResolveExpression(expression)) { return replacement; }
        }
        // Resolved identity takes precedence over the syntax variant, including
        // ANSI quoted identifiers represented as literals and qualified members.
        if (Bindings.Names) {
            if (const auto* id = Bindings.Names->ColumnReferences.FindPtr(&expression)) {
                const auto* binding = Bindings.Columns.FindPtr(*id);
                if (binding && *binding) { return *binding; }
                if (Bindings.ResolveColumn) {
                    if (auto value = Bindings.ResolveColumn(*id)) { return value; }
                }
                Error(expression.Range, TStringBuilder() << "Missing expression binding for column " << *id);
            }
        }
        return std::visit([&](const auto& value) -> TNode {
            using T = std::decay_t<decltype(value)>;
            if constexpr (std::is_same_v<T, TLiteral>) {
                return Literal(value, expression.Range);
            } else if constexpr (std::is_same_v<T, TName>) {
                if (value.Module) {
                    auto module = Identifier(*value.Module);
                    if (AsciiEqualsIgnoreCase(module, "DateTime")) { module = "DateTime2"; }
                    return Call(pos, "Udf", {Atom(pos, module + "." + Identifier(value.Name))});
                }
                if (Bindings.Names && Bindings.Names->TypeReferences.contains(&expression)) {
                    TTypeSyntax type;
                    type.Name = value.Name;
                    return Type(type);
                }
                Error(expression.Range, "Unresolved column reference");
            } else if constexpr (std::is_same_v<T, TParameter>) {
                if (Bindings.Names) {
                    if (const auto* reference = Bindings.Names->BindingReferences.FindPtr(&expression)) {
                        if (const auto* argument = Locals.FindPtr(*reference)) { return *argument; }
                        const auto* definition = Bindings.Names->Definitions.FindPtr(*reference);
                        if (!definition) { Error(expression.Range, "Lambda argument is outside its lexical scope"); }
                        // Lower afresh per use: YQL lambdas are polymorphic and
                        // annotation may specialize/rewrite each application.
                        return Expression(**definition);
                    }
                }
                const auto name = "$" + Identifier({value.Spelling.substr(1), expression.Range});
                const auto* binding = Bindings.Parameters.FindPtr(name);
                if (!binding || !*binding) {
                    Error(expression.Range, TStringBuilder() << "Missing parameter binding for " << value.Spelling);
                }
                return *binding;
            } else if constexpr (std::is_same_v<T, TLambda>) {
                if (!Bindings.Names) { Error(expression.Range, "Lambda lowering requires resolved lexical bindings"); }
                auto outer = Locals;
                Y_DEFER { Locals = std::move(outer); };
                TExprNode::TListType arguments;
                for (const auto& parameter : value.Parameters) {
                    auto argument = Ctx.NewArgument(pos, parameter.Spelling);
                    Locals[&parameter] = argument;
                    arguments.push_back(std::move(argument));
                }
                // Definitions in the body are substituted through the resolver's
                // identity links. Outer argument bindings remain available for
                // nested closures even when an inner parameter has the same name.
                auto body = Expression(*value.Body);
                return Ctx.NewLambda(pos, Ctx.NewArguments(pos, std::move(arguments)), std::move(body));
            } else if constexpr (std::is_same_v<T, TUnary>) {
                if (value.Op == EUnaryOp::Minus) {
                    if (const auto* literal = std::get_if<TLiteral>(&value.Operand->Value);
                        literal && literal->Kind == ELiteralKind::Integer) {
                        // Parse sign together with magnitude so the minimum signed integer
                        // is accepted even though its positive magnitude exceeds signed max.
                        return Integer(literal->Spelling, expression.Range, true);
                    }
                }
                auto operand = Expression(*value.Operand);
                switch (value.Op) {
                    case EUnaryOp::Plus: return Call(pos, "Plus", {operand});
                    case EUnaryOp::Minus: return Call(pos, Settings.CheckedOps ? "CheckedMinus" : "Minus", {operand});
                    case EUnaryOp::BitNot: return Call(pos, "BitNot", {operand});
                    case EUnaryOp::Not: return Call(pos, "Not", {operand});
                    case EUnaryOp::IsNull: return Call(pos, "Not", {Call(pos, "Exists", {operand})});
                    case EUnaryOp::IsNotNull: return Call(pos, "Not", {Call(pos, "Not", {Call(pos, "Exists", {operand})})});
                }
                Y_UNREACHABLE();
            } else if constexpr (std::is_same_v<T, TBinary>) {
                auto left = Expression(*value.Left);
                auto right = Expression(*value.Right);
                if (value.Op == EBinaryOp::Divide && !Settings.ClassicDivision) {
                    left = Call(pos, "SafeCast", {left, Call(pos, "DataType", {Atom(pos, "Double")})});
                }
                return Call(pos, BinaryName(value.Op), {left, right});
            } else if constexpr (std::is_same_v<T, TCall>) {
                return Function(value, expression.Range);
            } else if constexpr (std::is_same_v<T, TMember>) {
                return Call(pos, "SqlAccess", {Atom(pos, "struct"), Expression(*value.Object),
                    Atom(Pos(value.Member.Range), Identifier(value.Member))});
            } else if constexpr (std::is_same_v<T, TIndex>) {
                return Call(pos, "SqlAccess", {Atom(pos, "dict"), Expression(*value.Object), Expression(*value.Index)});
            } else if constexpr (std::is_same_v<T, TTuple>) {
                TExprNode::TListType items;
                for (const auto& item : value.Elements) {
                    if (item.Alias) {
                        Unsupported(expression.Range, "named tuple elements");
                    }
                    items.push_back(Expression(*item.Expression));
                }
                return Ctx.NewList(pos, std::move(items));
            } else if constexpr (std::is_same_v<T, TList>) {
                TExprNode::TListType items;
                for (const auto& item : value.Elements) {
                    items.push_back(Expression(*item));
                }
                return Call(pos, "AsListMayWarn", std::move(items));
            } else if constexpr (std::is_same_v<T, TCase>) {
                // YQL SQL requires ELSE; do not silently add standard SQL NULL.
                if (!value.Else) {
                    Error(expression.Range, "ELSE is required");
                }
                auto operand = value.Operand ? Expression(*value.Operand) : TNode{};
                TVector<std::pair<TNode, TNode>> branches;
                for (const auto& branch : value.Branches) {
                    auto condition = Expression(*branch.When);
                    if (operand) {
                        condition = Call(pos, "==", {operand, condition});
                    }
                    branches.emplace_back(condition, Expression(*branch.Then));
                }
                // Match SQL v1's balanced CASE tree. Predicates stay in source
                // order, so the first matching WHEN still wins.
                const auto reduce = [&](const auto& self, size_t begin, size_t end) -> std::pair<TNode, TNode> {
                    if (end - begin == 1) { return branches[begin]; }
                    const auto mid = begin + (end - begin) / 2;
                    auto left = self(self, begin, mid);
                    auto right = self(self, mid, end);
                    TExprNode::TListType predicates;
                    for (size_t i = begin; i < end; ++i) { predicates.push_back(branches[i].first); }
                    return {Call(pos, "Or", std::move(predicates)),
                        Call(pos, "If", {Predicate(pos, left.first), left.second, right.second})};
                };
                Y_ENSURE(!branches.empty());
                auto result = reduce(reduce, 0, branches.size());
                return Call(pos, "If", {Predicate(pos, result.first), result.second, Expression(*value.Else)});
            } else if constexpr (std::is_same_v<T, TCast>) {
                return Call(pos, value.Bitcast ? "BitCast" : "SafeCast", {Expression(*value.Value), Type(value.Type)});
            } else if constexpr (std::is_same_v<T, TBetween>) {
                const auto input = Expression(*value.Value);
                const auto lower = Expression(*value.Lower);
                const auto upper = Expression(*value.Upper);
                const auto between = [&](TNode lo, TNode hi) {
                    return Call(pos, "And", {Call(pos, ">=", {input, lo}), Call(pos, "<=", {input, hi})});
                };
                auto result = between(lower, upper);
                if (value.Symmetric) {
                    result = Call(pos, "Or", {result, between(upper, lower)});
                }
                return value.Negated ? Call(pos, "Not", {result}) : result;
            } else if constexpr (std::is_same_v<T, TIn>) {
                TExprNode::TListType options;
                const auto option = [&](TStringBuf name) { options.push_back(Ctx.NewList(pos, {Atom(pos, name)})); };
                if (value.Compact) { option("isCompact"); }
                if (!Settings.AnsiIn) { option("warnNoAnsi"); }
                else if (*Settings.AnsiIn) { option("ansi"); }
                // SqlIn owns SQL three-valued membership semantics and expects the
                // collection first. Expanding into equality/Or here would bypass its
                // NULL handling and ANSI compatibility options.
                auto result = Call(pos, "SqlIn", {Expression(*value.Collection), Expression(*value.Value),
                    Ctx.NewList(pos, std::move(options))});
                return value.Negated ? Call(pos, "Not", {result}) : result;
            } else if constexpr (std::is_same_v<T, TPatternMatch>) {
                return Pattern(value, expression.Range);
            } else if constexpr (std::is_same_v<T, TJson>) {
                return Json(value, expression.Range);
            } else if constexpr (std::is_same_v<T, TSubquery> || std::is_same_v<T, TExists>) {
                Unsupported(expression.Range, "relational subquery lowering");
            } else {
                static_assert(std::is_same_v<T, TStar>);
                Unsupported(expression.Range, "star expansion in scalar expressions");
            }
        }, expression.Value);
    }

    TNode AlterTableTiers(const TAlterTableTiers& ddl, const TNameResolutionSettings& names) {
        const auto pos = Pos(ddl.Range);
        const auto tablePos = Pos(ddl.Table.Range);
        const auto table = Identifier(ddl.Table);
        if (table.empty()) {
            Error(ddl.Table.Range, "Expected a table name");
        }
        const auto path = names.ResolveTablePath(names.DefaultCluster, table);
        TExprNode::TListType actions;
        // The provider accepts one settings list per tier in each action. An
        // ALTER can also refine a tier added in the same schema transaction.
        for (auto kind : {EDataPlacementActionKind::Add, EDataPlacementActionKind::Alter}) {
            THashMap<TString, size_t> indices;
            TVector<TExprNode::TListType> tiers;
            THashSet<std::pair<size_t, TString>> seen;
            for (const auto& action : ddl.Actions) {
                if (action.Kind != kind) {
                    continue;
                }
                const auto name = Identifier(action.Name);
                if (name.empty()) {
                    Error(action.Name.Range, "Expected a tier name");
                }
                const auto [it, inserted] = indices.emplace(name, tiers.size());
                if (inserted) {
                    const auto namePos = Pos(action.Name.Range);
                    tiers.emplace_back().push_back(Ctx.NewList(namePos, {Atom(namePos, "name"), Atom(namePos, name)}));
                } else if (kind == EDataPlacementActionKind::Add) {
                    Error(action.Name.Range, TStringBuilder() << "Duplicate ADD TIER for '" << name << "'");
                }
                for (const auto& setting : action.Settings) {
                    const auto key = to_lower(Identifier(setting.Name));
                    if (!seen.emplace(it->second, key).second) {
                        Error(setting.Name.Range, TStringBuilder() << "Duplicate setting '" << key << "' for tier '" << name << "'");
                    }
                    const auto keyPos = Pos(setting.Name.Range);
                    tiers[it->second].push_back(Ctx.NewList(keyPos, {Atom(keyPos, key), TierSettingValue(key, setting)}));
                }
            }
            if (!tiers.empty()) {
                TExprNode::TListType entries;
                for (auto& tier : tiers) {
                    const auto tierPos = tier.front()->Pos();
                    entries.push_back(Ctx.NewList(tierPos, std::move(tier)));
                }
                actions.push_back(Ctx.NewList(pos, {
                    Atom(pos, kind == EDataPlacementActionKind::Add ? "addTiers" : "alterTiers"),
                    Ctx.NewList(pos, std::move(entries))}));
            }
        }
        return Call(pos, "Write!", {
            Ctx.NewWorld(pos),
            Call(pos, "DataSink", {Atom(pos, "kikimr"), Atom(pos, names.DefaultCluster)}),
            Call(tablePos, "Key", {Ctx.NewList(tablePos, {Atom(tablePos, "tablescheme"),
                Call(tablePos, "String", {Atom(tablePos, path)})})}),
            Call(pos, "Void", {}),
            Ctx.NewList(pos, {
                Ctx.NewList(pos, {Atom(pos, "mode"), Atom(pos, "alter")}),
                Ctx.NewList(pos, {Atom(pos, "actions"), Ctx.NewList(pos, std::move(actions))})})});
    }

private:
    TNode TierSettingValue(TStringBuf key, const TDataPlacementSetting& setting) {
        ELiteralKind expected;
        if (key == "data" || key == "compression" || key == "cache_mode") {
            expected = ELiteralKind::String;
        } else if (key == "compression_level") {
            expected = ELiteralKind::Integer;
        } else if (key == "key_index_in_descriptor" || key == "group_indexes_in_descriptor") {
            expected = ELiteralKind::Boolean;
        } else {
            Error(setting.Name.Range, TStringBuilder() << "Unknown tier setting '" << key << "'");
        }
        if (setting.Value.Kind != expected) {
            Error(setting.ValueRange, TStringBuilder() << "Expected "
                << (expected == ELiteralKind::String ? "a string" : expected == ELiteralKind::Integer ? "an integer" : "a boolean")
                << " for tier setting '" << key << "'");
        }
        auto value = Literal(setting.Value, setting.ValueRange);
        if (expected == ELiteralKind::String && !value->IsCallable("String") && !value->IsCallable("Utf8")) {
            Error(setting.ValueRange, TStringBuilder() << "Expected a string for tier setting '" << key << "'");
        }
        i32 level;
        if (key == "compression_level" && !TryFromString(value->Head().Content(), level)) {
            Error(setting.ValueRange, "COMPRESSION_LEVEL is out of Int32 range");
        }
        return value;
    }

    TPositionHandle Pos(const TSourceRange& range) {
        return Ctx.AppendPosition(TPosition(range.Column + 1, range.Line, Script.File));
    }

    [[noreturn]] void Error(const TSourceRange& range, const TString& message) {
        Ctx.AddError(TIssue(Ctx.GetPosition(Pos(range)), TStringBuilder() << "New YQL expression lowering: " << message));
        throw TLoweringError{};
    }

    [[noreturn]] void Unsupported(const TSourceRange& range, TStringBuf feature) const {
        ythrow TNewYqlParserFallback() << "New YQL expression lowering does not support " << feature
            << " at " << Script.File << ":" << range.Line << ":" << range.Column + 1;
    }

    TNode Atom(TPositionHandle pos, TStringBuf value) { return Ctx.NewAtom(pos, value); }
    TNode Call(TPositionHandle pos, TStringBuf name, TExprNode::TListType args) {
        return Ctx.NewCallable(pos, name, std::move(args));
    }

    TNode Json(const TJson& json, const TSourceRange& range) {
        const auto pos = Pos(range);
        auto input = Expression(*json.Input);
        if (input->IsCallable("Null")) {
            input = Call(pos, "Nothing", {Call(pos, "OptionalType", {Call(pos, "DataType", {Atom(pos, "Json")})})});
        }
        TExprNode::TListType variables;
        for (const auto& variable : json.Variables) {
            const auto& alias = *variable.Alias;
            const auto name = alias.Spelling.StartsWith('\'') || alias.Spelling.StartsWith('"')
                ? Decode(alias.Spelling, alias.Range) : Identifier(alias);
            variables.push_back(Ctx.NewList(pos, {Atom(pos, name), Expression(*variable.Expression)}));
        }
        TExprNode::TListType args = {input, Call(pos, "Utf8", {Atom(pos, Decode(json.Path, range))}),
            Call(pos, "JsonVariables", std::move(variables))};
        if (json.Kind == EJsonKind::Exists) {
            if (json.ExistsHandler == "UNKNOWN") {
                args.push_back(Call(pos, "Nothing", {Call(pos, "OptionalType", {Call(pos, "DataType", {Atom(pos, "Bool")})})}));
            } else if (json.ExistsHandler != "ERROR") {
                args.push_back(Call(pos, "Just", {Call(pos, "Bool", {Atom(pos, json.ExistsHandler == "TRUE" ? "true" : "false")})}));
            }
            return Call(pos, "JsonExists", std::move(args));
        }
        const TJsonHandler* onEmpty = nullptr;
        const TJsonHandler* onError = nullptr;
        for (const auto& handler : json.Handlers) {
            auto& target = handler.OnEmpty ? onEmpty : onError;
            if (target) { Error(range, "Only one ON EMPTY and one ON ERROR clause are allowed"); }
            if (handler.OnEmpty && onError) { Error(range, "ON EMPTY clause must be before ON ERROR clause"); }
            target = &handler;
        }
        if (json.Kind == EJsonKind::Value) {
            for (const auto* handler : {onEmpty, onError}) {
                args.push_back(Atom(pos, handler && handler->Action == "ERROR" ? "Error" : "DefaultValue"));
                args.push_back(handler && handler->Value ? Expression(*handler->Value) : Call(pos, "Null", {}));
            }
            if (json.Returning) { args.push_back(Type(*json.Returning)); }
            return Call(pos, "JsonValue", std::move(args));
        }
        const auto wrap = json.Wrapper == "WITH" ? "Wrap" : json.Wrapper == "CONDITIONAL" ? "ConditionalWrap" : "NoWrap";
        if (onEmpty && TStringBuf(wrap) != "NoWrap") { Error(range, "ON EMPTY is prohibited with WRAPPER"); }
        args.push_back(Atom(pos, wrap));
        for (const auto* handler : {onEmpty, onError}) {
            args.push_back(Atom(pos, !handler || handler->Action == "NULL" ? "Null"
                : handler->Action == "ERROR" ? "Error" : handler->Action == "EMPTYARRAY" ? "EmptyArray" : "EmptyObject"));
        }
        return Call(pos, "JsonQuery", std::move(args));
    }

    TNode Pattern(const TPatternMatch& value, const TSourceRange& range) {
        const auto pos = Pos(range);
        auto input = Expression(*value.Value);
        auto pattern = Expression(*value.Pattern);
        if (value.Op != EPatternOp::Like && value.Op != EPatternOp::ILike) {
            if (value.Op == EPatternOp::Glob) { Unsupported(range, "GLOB patterns"); }
            if (value.Escape) { Error(range, "ESCAPE is only supported for LIKE and ILIKE"); }
            auto matcher = Call(pos, "Udf", {Atom(pos, value.Op == EPatternOp::Match ? "Re2.Match" : "Re2.Grep"),
                Ctx.NewList(pos, {pattern, Call(pos, "Null", {})})});
            auto result = Call(pos, "Apply", {matcher, input});
            return value.Negated ? Call(pos, "Not", {result}) : result;
        }
        TNode escape;
        if (value.Escape) {
            escape = Expression(*value.Escape);
            if (!escape->IsCallable("String") || escape->Head().Content().size() != 1) {
                Error(value.Escape->Range, "ESCAPE clause requires a single-character String literal");
            }
            const auto c = escape->Head().Content().front();
            if (c == '%' || c == '_' || c == '\\' || !IsAscii(c)) {
                Error(value.Escape->Range, "Unsupported ESCAPE character");
            }
        }
        TExprNode::TListType escapeArgs = {Call(pos, "Udf", {Atom(pos, "Re2.PatternFromLike")}), pattern};
        if (escape) { escapeArgs.push_back(escape); }
        auto escaped = Call(pos, "Apply", std::move(escapeArgs));
        auto options = Call(pos, "NamedApply", {Call(pos, "Udf", {Atom(pos, "Re2.Options")}), Ctx.NewList(pos, {}),
            Call(pos, "AsStruct", {Ctx.NewList(pos, {Atom(pos, "CaseSensitive"),
                Call(pos, "Bool", {Atom(pos, value.Op == EPatternOp::Like ? "true" : "false")})})})});
        auto matcher = Call(pos, "AssumeStrict", {Call(pos, "Udf", {Atom(pos, "Re2.Match"), Ctx.NewList(pos, {escaped, options})})});
        auto result = Call(pos, "Apply", {matcher, input});
        if (pattern->IsCallable({"String", "Utf8"})) {
            // Match SQL v1's literal-pattern decomposition. '_' interrupts a
            // fixed prefix/suffix; adjacent '%' characters form one separator.
            // ASCII metacharacters cannot split a UTF-8 code point.
            struct TPart {
                TString Prefix;
                TString Suffix;
                bool Simple = true;
            };
            TVector<TPart> parts;
            TPart part;
            bool inEscape = false, previousPercent = false;
            const TString text(pattern->Head().Content());
            for (const auto c : text) {
                if (!inEscape && escape && c == escape->Head().Content().front()) {
                    inEscape = true;
                    continue;
                }
                if (!inEscape && c == '%') {
                    if (!previousPercent) { parts.push_back(std::move(part)); }
                    part = {};
                    previousPercent = true;
                    continue;
                }
                if (!inEscape && c == '_') {
                    part.Simple = false;
                    part.Suffix.clear();
                } else {
                    if (part.Simple) { part.Prefix.push_back(c); }
                    part.Suffix.push_back(c);
                }
                inEscape = false;
                previousPercent = false;
            }
            if (inEscape) { Error(range, "LIKE pattern should not end with escape symbol"); }
            parts.push_back(std::move(part));
            const bool mayIgnoreCase = pattern->IsCallable("Utf8") ? ToLowerUTF8(text) == ToUpperUTF8(text)
                : std::none_of(text.begin(), text.end(), [](char c) { return !IsAscii(c) || IsAsciiAlpha(c); });
            if (value.Op == EPatternOp::Like || mayIgnoreCase || Settings.OptimizeSimpleIlike) {
                const bool insensitive = value.Op == EPatternOp::ILike && !mayIgnoreCase;
                const auto literal = [&](const TString& text) { return Call(pos, pattern->Content(), {Atom(pos, text)}); };
                const auto test = [&](TStringBuf name, const TString& text) { return Call(pos, name, {input, literal(text)}); };
                const auto starts = insensitive ? "StartsWithIgnoreCase" : "StartsWith";
                const auto ends = insensitive ? "EndsWithIgnoreCase" : "EndsWith";
                const auto& first = parts.front();
                if (parts.size() == 1 && first.Simple) {
                    result = test(insensitive ? "EqualsIgnoreCase" : "==", first.Suffix);
                } else if (!first.Prefix.empty()) {
                    auto prefix = test(starts, first.Prefix);
                    if (Settings.AnsiLike && first.Simple && parts.size() == 2 && parts.back().Simple) {
                        if (parts.back().Suffix.empty()) {
                            result = prefix;
                        } else {
                            auto size = Call(pos, ">=", {Call(pos, "Size", {input}),
                                Call(pos, "Uint32", {Atom(pos, ToString(first.Prefix.size() + parts.back().Suffix.size()))})});
                            result = Call(pos, "And", {size, prefix, test(ends, parts.back().Suffix)});
                        }
                    } else {
                        result = Call(pos, "And", {prefix, result});
                    }
                } else if (Settings.AnsiLike && std::all_of(parts.begin(), parts.end(), [](const auto& part) { return part.Simple; })) {
                    if (parts.size() == 3 && parts.back().Prefix.empty()) {
                        result = test(insensitive ? "StringContainsIgnoreCase" : "StringContains", parts[1].Prefix);
                    } else if (parts.size() == 2) {
                        result = test(ends, parts[1].Prefix);
                    }
                } else if (Settings.AnsiLike && !parts.back().Suffix.empty()) {
                    result = Call(pos, "And", {test(ends, parts.back().Suffix), result});
                }
            }
        }
        return value.Negated ? Call(pos, "Not", {result}) : result;
    }

    // YQL If requires a definite Bool. SQL unknown conditions take the false
    // branch, so normalize Optional<Bool> at the conditional boundary.
    TNode Predicate(TPositionHandle pos, TNode expression) {
        return Call(pos, "Coalesce", {expression, Call(pos, "Bool", {Atom(pos, "false")})});
    }

    TString Decode(const TString& text, const TSourceRange& range) {
        if (text.size() < 2 || text.front() != text.back()) {
            Error(range, "Invalid quoted value");
        }
        if (Script.AnsiLexer && text.front() != '`') {
            auto result = text.substr(1, text.size() - 2);
            SubstGlobal(result, TString(2, text.front()), TString(1, text.front()));
            return result;
        }
        TString result;
        TStringOutput output(result);
        size_t read = 0;
        const TStringBuf atom(text.data() + 1, text.size() - 1);
        const auto status = UnescapeArbitraryAtom(atom, text.front(), &output, &read);
        if (status != EUnescapeResult::OK || read != atom.size()) {
            Error(range, TStringBuilder() << "Invalid escape: " << UnescapeResultToString(status));
        }
        return result;
    }

    TString Identifier(const TIdentifier& identifier) {
        const auto& name = identifier.Spelling;
        return !name.empty() && (name.front() == '`' || name.front() == '"' || name.front() == '\'')
            ? Decode(name, identifier.Range) : name;
    }

    // Accumulate an unsigned magnitude with overflow checks before selecting
    // a signed/unsigned width. Keeping the sign separate avoids overflowing
    // when spelling the minimum Int64 or a suffix-constrained negative literal.
    TNode Integer(const TString& spelling, const TSourceRange& range, bool negative = false) {
        const auto pos = Pos(range);
        const auto text = to_lower(spelling);
        size_t end = text.size();
        if (end > 1 && TStringBuf("lstibn").Contains(text[end - 1])) { --end; }
        if (end > 1 && (text[end - 1] == 'u' || text[end - 1] == 'p')) { --end; }
        const auto suffix = text.substr(end);
        if (suffix.Contains('p')) { Unsupported(range, "PostgreSQL numeric literals"); }
        ui64 base = 10;
        size_t begin = 0;
        if (end > 2 && text[0] == '0') {
            if (text[1] == 'x') { base = 16; begin = 2; }
            else if (text[1] == 'o') { base = 8; begin = 2; }
            else if (text[1] == 'b') { base = 2; begin = 2; }
        }
        ui64 magnitude = 0;
        for (size_t i = begin; i < end; ++i) {
            const auto c = text[i];
            const ui64 digit = c >= '0' && c <= '9' ? c - '0' : c >= 'a' && c <= 'f' ? c - 'a' + 10 : base;
            if (digit >= base || magnitude > (std::numeric_limits<ui64>::max() - digit) / base) {
                Error(range, "Invalid integer literal or integer overflow");
            }
            magnitude = magnitude * base + digit;
        }
        TString type;
        if (suffix.empty()) {
            if (negative && magnitude > (ui64(1) << 63)) { Error(range, "Negative integer overflow"); }
            type = magnitude <= ui64(std::numeric_limits<i32>::max()) + negative ? "Int32"
                : magnitude <= ui64(std::numeric_limits<i64>::max()) + negative ? "Int64" : "Uint64";
        } else {
            static const THashMap<TString, TString> types = {{"u", "Uint32"}, {"ul", "Uint64"},
                {"ut", "Uint8"}, {"t", "Int8"}, {"l", "Int64"}, {"us", "Uint16"}, {"s", "Int16"}};
            const auto* found = types.FindPtr(suffix);
            if (!found) { Error(range, "Invalid integer suffix"); }
            type = *found;
        }
        // A minus applied to an unsigned literal is still an arithmetic operation;
        // it must not silently change the explicit unsigned type to a signed one.
        const bool signedNegative = negative && type.StartsWith("Int");
        auto result = Call(pos, type, {Atom(pos, (signedNegative ? "-" : "") + ToString(magnitude))});
        return negative && !signedNegative ? Call(pos, Settings.CheckedOps ? "CheckedMinus" : "Minus", {result}) : result;
    }

    TNode Literal(const TLiteral& value, const TSourceRange& range) {
        const auto pos = Pos(range);
        switch (value.Kind) {
            case ELiteralKind::Integer: return Integer(value.Spelling, range);
            case ELiteralKind::Boolean: return Call(pos, "Bool", {Atom(pos, to_lower(value.Spelling))});
            case ELiteralKind::Null: return Call(pos, "Null", {});
            case ELiteralKind::Real: {
                auto text = value.Spelling;
                if (to_lower(text).Contains('p')) { Unsupported(range, "PostgreSQL numeric literals"); }
                const bool isFloat = AsciiEqualsIgnoreCase(text.substr(text.size() - 1), "f");
                if (isFloat) { text.pop_back(); }
                return Call(pos, isFloat ? "Float" : "Double", {Atom(pos, text)});
            }
            case ELiteralKind::String: {
                auto text = value.Spelling;
                if (Script.AnsiLexer && text.StartsWith('"')) { Error(range, "Unresolved quoted column reference"); }
                // An explicit SQL suffix overrides the default string type. Decode
                // escapes only after removing the suffix; otherwise a suffix could be
                // misinterpreted as part of the quoted value.
                TString type = Settings.UnicodeLiterals ? "Utf8" : "String";
                const auto lower = to_lower(text);
                if (lower.EndsWith('p') || lower.EndsWith("pt") || lower.EndsWith("pb") || lower.EndsWith("pv")) {
                    Unsupported(range, "PostgreSQL string literals");
                }
                if (lower.EndsWith('u')) { type = "Utf8"; text.pop_back(); }
                else if (lower.EndsWith('s')) { type = "String"; text.pop_back(); }
                else if (lower.EndsWith('j')) { type = "Json"; text.pop_back(); }
                else if (lower.EndsWith('y')) { type = "Yson"; text.pop_back(); }
                TString content;
                if (text.size() >= 4 && text.StartsWith("@@") && text.EndsWith("@@")) {
                    content = text.substr(2, text.size() - 4);
                    SubstGlobal(content, "@@@@", "@@");
                } else {
                    content = Decode(text, range);
                }
                return Call(pos, type, {Atom(pos, content)});
            }
            case ELiteralKind::Blob: Unsupported(range, "blob literals");
        }
        Y_UNREACHABLE();
    }

    // Callable selection preserves SQL warning and checked-arithmetic modes.
    // The shared type rules subsequently choose operand coercions and NULL types.
    TStringBuf BinaryName(EBinaryOp op) const {
        switch (op) {
            case EBinaryOp::Or: return "Or";
            case EBinaryOp::And: return "And";
            case EBinaryOp::Xor: return "Xor";
            case EBinaryOp::Equal: return "==";
            case EBinaryOp::NotEqual: return "!=";
            case EBinaryOp::Less: return "<";
            case EBinaryOp::LessOrEqual: return "<=";
            case EBinaryOp::Greater: return ">";
            case EBinaryOp::GreaterOrEqual: return ">=";
            case EBinaryOp::IsDistinctFrom: return "IsDistinctFrom";
            case EBinaryOp::IsNotDistinctFrom: return "IsNotDistinctFrom";
            case EBinaryOp::Add: return Settings.CheckedOps ? "CheckedAdd" : "+MayWarn";
            case EBinaryOp::Subtract: return Settings.CheckedOps ? "CheckedSub" : "-MayWarn";
            case EBinaryOp::Multiply: return Settings.CheckedOps ? "CheckedMul" : "*MayWarn";
            case EBinaryOp::Divide: return Settings.CheckedOps && Settings.ClassicDivision ? "CheckedDiv" : "/MayWarn";
            case EBinaryOp::Modulo: return Settings.CheckedOps ? "CheckedMod" : "%MayWarn";
            case EBinaryOp::BitAnd: return "BitAnd";
            case EBinaryOp::BitOr: return "BitOr";
            case EBinaryOp::BitXor: return "BitXor";
            case EBinaryOp::ShiftLeft: return "ShiftLeft";
            case EBinaryOp::ShiftRight: return "ShiftRight";
            case EBinaryOp::RotateLeft: return "RotLeft";
            case EBinaryOp::RotateRight: return "RotRight";
            case EBinaryOp::Concat: return "Concat";
            case EBinaryOp::Coalesce: return "Coalesce";
        }
        Y_UNREACHABLE();
    }

    // Build type expressions rather than assigning type annotations manually.
    // This reuses the existing validation for aliases, Decimal parameters and
    // container nesting through the shared callable type rules.
    TNode Type(const TTypeSyntax& type) {
        const auto pos = Pos(type.Name.Range);
        if (type.Binding) { Unsupported(type.Name.Range, "bound type expressions"); }
        const auto name = to_lower(Identifier(type.Name));
        TExprNode::TListType args;
        for (const auto& arg : type.Arguments) { args.push_back(Type(arg)); }
        TNode result;
        if (name == "struct") {
            for (const auto& member : type.Members) {
                Y_ENSURE(member.Name);
                const auto& tag = *member.Name;
                TString label;
                if (const auto* id = std::get_if<TIdentifier>(&tag.Value)) { label = Identifier(*id); }
                else if (const auto* literal = std::get_if<TLiteral>(&tag.Value)) { label = Decode(literal->Spelling, tag.Range); }
                else { Unsupported(tag.Range, "bound struct field names"); }
                args.push_back(Ctx.NewList(pos, {Atom(pos, label), Type(member.Type)}));
            }
            result = Call(pos, "StructType", std::move(args));
        } else if (!type.Members.empty() || !type.Tags.empty()) {
            Unsupported(type.Name.Range, "variant and tagged type expressions");
        } else if (name == "decimal") {
            args.push_back(Atom(pos, "Decimal"));
            for (const auto& parameter : type.Parameters) {
                if (const auto* literal = std::get_if<TLiteral>(&parameter->Value)) {
                    args.push_back(Integer(literal->Spelling, parameter->Range)->HeadPtr());
                } else {
                    if (!Bindings.Names) { Unsupported(parameter->Range, "bound Decimal parameters outside scalar expressions"); }
                    // Lambda application must substitute the bound value before
                    // Decimal's shared type rules validate precision and scale.
                    args.push_back(Call(Pos(parameter->Range), "EvaluateAtom", {Expression(*parameter)}));
                }
            }
            result = Call(pos, "DataType", std::move(args));
        } else if (name == "set") {
            args.push_back(Call(pos, "VoidType", {}));
            result = Call(pos, "DictType", std::move(args));
        } else {
            static const THashMap<TString, TString> constructors = {{"optional", "OptionalType"}, {"list", "ListType"},
                {"tuple", "TupleType"}, {"dict", "DictType"}, {"stream", "StreamType"}, {"flow", "FlowType"},
                {"null", "NullType"}};
            if (const auto* constructor = constructors.FindPtr(name)) {
                result = Call(pos, *constructor, std::move(args));
            } else if (auto simple = LookupSimpleTypeBySqlAlias(std::string_view(name.data(), name.size()), Settings.FlexibleTypes)) {
                const TString canonical(*simple);
                if (NUdf::FindDataSlot(canonical)) {
                    result = Call(pos, "DataType", {Atom(pos, canonical)});
                } else {
                    result = Call(pos, canonical + "Type", {});
                }
            } else if (name.StartsWith("pg") && name.size() > 2) {
                result = Call(pos, "PgType", {Atom(pos, name.substr(2))});
            } else {
                Unsupported(type.Name.Range, "this type expression");
            }
        }
        for (ui32 i = 0; i < type.OptionalDepth; ++i) { result = Call(pos, "OptionalType", {result}); }
        return result;
    }

    // SQL aggregate/window modifiers are not ordinary scalar-call arguments.
    // Reject them before considering explicit bindings or builtins, otherwise
    // a familiar function spelling could accidentally lose relational semantics.
    TNode Function(const TCall& call, const TSourceRange& range) {
        const auto pos = Pos(range);
        if (call.Over || call.Filter || call.StarArgument || call.Quantifier != ESetQuantifier::Default
            || call.NullTreatment != ENullTreatment::Default) {
            Unsupported(range, "aggregate and window call modifiers");
        }
        TExprNode::TListType args;
        for (const auto& arg : call.Arguments) {
            if (arg.Alias) { Unsupported(range, "named function arguments"); }
            args.push_back(Expression(*arg.Expression));
        }
        if (!std::holds_alternative<TName>(call.Callable->Value)) {
            auto callable = Expression(*call.Callable);
            if (callable->IsCallable("Udf") && callable->ChildrenSize() == 1) {
                // Unconfigured SQL UDF values use named application. Configured
                // factories such as Re2::Match(pattern) retain ordinary Apply.
                return Call(pos, "NamedApply", {callable, Ctx.NewList(pos, std::move(args)), Call(pos, "AsStruct", {})});
            }
            args.insert(args.begin(), std::move(callable));
            return Call(pos, "Apply", std::move(args));
        }
        const auto* name = std::get_if<TName>(&call.Callable->Value);
        if (!name) { Unsupported(range, "dynamic call targets"); }
        auto spelling = Identifier(name->Name);
        const auto key = name->Module ? Identifier(*name->Module) + "::" + spelling : spelling;
        if (const auto* callable = Bindings.Callables.FindPtr(key); callable && *callable) {
            args.insert(args.begin(), *callable);
            return Call(pos, "Apply", std::move(args));
        }
        if (name->Module) {
            auto module = Identifier(*name->Module);
            // The Yql namespace exposes core callables directly, retaining
            // their case-sensitive names and shared annotation rules.
            if (AsciiEqualsIgnoreCase(module, "Yql")) { return Call(pos, spelling, std::move(args)); }
            if (AsciiEqualsIgnoreCase(module, "DateTime")) { module = "DateTime2"; }
            if (AsciiEqualsIgnoreCase(module, "Re2")
                && !AsciiEqualsIgnoreCase(spelling, "Options") && !AsciiEqualsIgnoreCase(spelling, "IsValidRegexp")) {
                if (AsciiEqualsIgnoreCase(spelling, "Capture") || AsciiEqualsIgnoreCase(TStringBuf(spelling).SubStr(0, 5), "multi")) {
                    Unsupported(range, "regular expression UDF type configuration");
                }
                if (args.size() != 1 && args.size() != 2) {
                    Error(range, "Re2 callable expects a pattern and optional options");
                }
                if (args.size() == 1) { args.push_back(Call(pos, "Null", {})); }
                return Call(pos, "Udf", {Atom(pos, "Re2." + spelling), Ctx.NewList(pos, std::move(args))});
            }
            // SqlCall delegates overload selection, optional lifting and UDF
            // type configuration to the shared YQL annotation machinery.
            return Call(pos, "SqlCall", {Atom(pos, module + "." + spelling),
                Ctx.NewList(pos, {Call(pos, "PositionalArgs", std::move(args))})});
        }
        if (const auto issue = NormalizeName(Ctx.GetPosition(pos), spelling)) {
            Error(range, issue->GetMessage());
        }
        if (spelling == "udf") {
            if (args.size() != 1 || !args.front()->IsCallable("Udf")) { Unsupported(range, "Udf type configuration"); }
            return args.front();
        }
        static const THashMap<TString, TString> clocks = {
            {"currentutcdate", "CurrentUtcDate"}, {"currentutcdatetime", "CurrentUtcDatetime"},
            {"currentutctimestamp", "CurrentUtcTimestamp"}};
        if (const auto* clock = clocks.FindPtr(spelling)) {
            for (auto& argument : args) { argument = Call(pos, "DependsOn", {argument}); }
            return Call(pos, *clock, std::move(args));
        }
        if (spelling == "decimal") {
            if (args.size() != 3 || !args[0]->IsCallable("String")
                || !args[1]->IsCallable("Int32") || !args[2]->IsCallable("Int32")) {
                Unsupported(range, "Decimal constructor without String, Int32, Int32 literals");
            }
            // Decimal's shared type annotator validates the value, precision
            // and scale. Its arguments are atoms, not scalar literal callables.
            return Call(pos, "Decimal", {args[0]->HeadPtr(), args[1]->HeadPtr(), args[2]->HeadPtr()});
        }
        // SQL date/time constructors accept ISO text; YQL data callables
        // require the encoded integer. Use the same MiniKQL parser as SQL v1
        // rather than implementing a second calendar/interval parser.
        static const THashMap<TString, TString> temporalTypes = {
            {"date", "Date"}, {"datetime", "Datetime"}, {"timestamp", "Timestamp"}, {"interval", "Interval"},
            {"date32", "Date32"}, {"datetime64", "Datetime64"}, {"timestamp64", "Timestamp64"}, {"interval64", "Interval64"}};
        if (const auto* type = temporalTypes.FindPtr(spelling)) {
            if (args.size() != 1 || !args.front()->IsCallable("String")) { Error(range, "Date/time constructor requires one String literal"); }
            const auto text = args.front()->Head().Content();
            const auto slot = *NUdf::FindDataSlot(*type);
            const auto value = NKikimr::NMiniKQL::ValueFromString(slot, NUdf::TStringRef(text.data(), text.size()));
            if (!value) { Error(range, "Invalid date/time literal"); }
            TString encoded;
            switch (slot) {
                case EDataSlot::Date: encoded = ToString(value.Get<ui16>()); break;
                case EDataSlot::Datetime: encoded = ToString(value.Get<ui32>()); break;
                case EDataSlot::Timestamp: encoded = ToString(value.Get<ui64>()); break;
                case EDataSlot::Date32: encoded = ToString(value.Get<i32>()); break;
                default: encoded = ToString(value.Get<i64>()); break;
            }
            return Call(pos, *type, {Atom(pos, encoded)});
        }
        if (spelling == "asatom" || spelling == "datatype" || spelling == "resourcetype") {
            if (args.size() != 1 || !args.front()->IsCallable("String")) { Error(range, "Expected one String literal"); }
            if (spelling == "asatom") { return args.front()->HeadPtr(); }
            return Call(pos, spelling == "datatype" ? "DataType" : "ResourceType", {args.front()->HeadPtr()});
        }
        if (spelling.StartsWith("pg") && spelling.size() > 2) {
            if (args.size() != 1 || !args.front()->IsCallable() || args.front()->ChildrenSize() != 1 || !args.front()->Head().IsAtom()) {
                Error(range, "PostgreSQL constructor requires one literal");
            }
            return Call(pos, "PgConst", {args.front()->HeadPtr(), Call(pos, "PgType", {Atom(pos, spelling.substr(2))})});
        }
        if (auto simple = LookupSimpleTypeBySqlAlias(std::string_view(spelling.data(), spelling.size()), Settings.FlexibleTypes);
            simple && NUdf::FindDataSlot(TString(*simple))) {
            if (args.size() != 1 || !args.front()->IsCallable("String")) { Error(range, "Data constructor requires one String literal"); }
            return Call(pos, TString(*simple), {args.front()->HeadPtr()});
        }
        if (spelling == "astuple") {
            return Ctx.NewList(pos, std::move(args));
        }
        if ((spelling == "if" || spelling == "ifstrict") && args.size() >= 2) {
            args[0] = Predicate(pos, args[0]);
            if (args.size() == 2) { args.push_back(Call(pos, "Null", {})); }
        }
        if ((spelling == "substring" || spelling == "find" || spelling == "rfind") && args.size() == 2) {
            args.push_back(Call(pos, "Null", {}));
        }
        // Only direct scalar builtins belong here. SQL aggregate names (e.g.
        // MIN/MAX/SUM) must not become similarly named scalar YQL callables.
        if (spelling == "randomuuid" || spelling == "randomnumber") {
            if (args.empty()) { Error(range, "Random function requires at least one dependency argument"); }
            for (auto& argument : args) { argument = Call(pos, "DependsOn", {argument}); }
            return Call(pos, spelling == "randomuuid" ? "RandomUuid" : "RandomNumber", std::move(args));
        }
        static const THashMap<TString, TString> builtins = {
            {"nothing", "Nothing"}, {"listfromrange", "ListFromRange"}, {"listconcat", "ListConcat"},
            {"optionaltype", "OptionalType"}, {"listtype", "ListType"}, {"dicttype", "DictType"},
            {"tupletype", "TupleType"}, {"structtype", "StructType"}, {"varianttype", "VariantType"},
            {"callabletype", "CallableType"}, {"taggedtype", "TaggedType"}, {"streamtype", "StreamType"},
            {"flowtype", "FlowType"}, {"voidtype", "VoidType"}, {"nulltype", "NullType"},
            {"emptylisttype", "EmptyListType"}, {"emptydicttype", "EmptyDictType"},
            {"abs", "Abs"}, {"coalesce", "Coalesce"}, {"if", "If"}, {"ifstrict", "IfStrict"}, {"just", "Just"},
            {"unwrap", "Unwrap"}, {"ensure", "EnsureWarn"}, {"exists", "Exists"}, {"length", "Size"}, {"len", "Size"},
            {"charlength", "Size"}, {"characterlength", "Size"},
            {"listlength", "Length"}, {"listhasitems", "HasItems"},
            {"aslist", "AsListMayWarn"}, {"asliststrict", "AsListStrict"},
            {"minof", "Min"}, {"least", "Min"}, {"maxof", "Max"}, {"greatest", "Max"},
            {"substring", "Substring"}, {"find", "Find"}, {"rfind", "RFind"},
            {"startswith", "StartsWith"}, {"endswith", "EndsWith"}, {"stringcontains", "StringContains"},
            {"bitnot", "BitNot"}, {"bitand", "BitAnd"}, {"bitor", "BitOr"}, {"bitxor", "BitXor"},
            {"countbits", "CountBits"}, {"shiftleft", "ShiftLeft"}, {"shiftright", "ShiftRight"},
            {"rotleft", "RotLeft"}, {"rotright", "RotRight"}, {"nullif", "NullIf"}, {"typeof", "TypeOf"}};
        const auto* builtin = builtins.FindPtr(spelling);
        if (!builtin) { Unsupported(range, "this SQL function"); }
        return Call(pos, *builtin, std::move(args));
    }

    const TScriptAST& Script;
    const TExpressionBindings& Bindings;
    TExprContext& Ctx;
    const TExpressionLoweringSettings& Settings;
    THashMap<const TParameter*, TNode> Locals;
};

} // namespace

TExprNode::TPtr LowerExpression(const TExpression& expression, const TScriptAST& script,
    const TExpressionBindings& bindings, TExprContext& ctx, const TExpressionLoweringSettings& settings)
{
    try {
        return TLowerer(script, bindings, ctx, settings).Expression(expression);
    } catch (const TLoweringError&) {
        return {};
    }
}

TExprNode::TPtr LowerAlterTableTiers(const TScriptAST& script, const TNameResolutionSettings& names, TExprContext& ctx) {
    try {
        const TExpressionBindings bindings;
        return TLowerer(script, bindings, ctx, {}).AlterTableTiers(script.AlterTableTiers.value(), names);
    } catch (const TLoweringError&) {
        return {};
    }
}

TExprNode::TPtr LowerType(const TTypeSyntax& type, const TScriptAST& script,
    TExprContext& ctx, const TExpressionLoweringSettings& settings)
{
    try {
        const TExpressionBindings bindings;
        return TLowerer(script, bindings, ctx, settings).TypeExpression(type);
    } catch (const TLoweringError&) {
        return {};
    }
}

} // namespace NKikimr::NKqp::NNewYql
