#include "kqp_name_resolver.h"
#include "kqp_new_parser.h"
#include "kqp_ast_visit.h"
#include "kqp_string_literal.h"

#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/sql_types/normalize_name.h>
#include <util/generic/hash_set.h>
#include <util/generic/scope.h>
#include <util/stream/str.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <yql/essentials/public/issue/yql_warning.h>

#include <algorithm>
#include <type_traits>

namespace NKikimr::NKqp::NNewYql {
namespace {

struct TResolutionError {
    NYql::TIssue Issue;
};

struct TVisibleColumn {
    TColumnId Id;
    TString Qualifier;
    bool Unqualified = true; // USING input keys remain available through their qualifiers.
};

// Columns retain source order for star expansion. Relations are tracked
// separately so a local alias shadows an outer relation even when the requested
// column is absent locally. Parent is borrowed only for the recursive visit.
struct TScope {
    TVector<TVisibleColumn> Columns;
    THashSet<TString> Relations;
    const TScope* Parent = nullptr;
    THashMap<TString, THashSet<TColumnId>> SameJoinKeys;
};

struct TCteBinding {
    const TQuery* Query;
    TVector<TColumnId> Columns;
};

using TCtes = THashMap<TString, TCteBinding>;
using TWindows = THashMap<TString, const TWindowDefinition*>;

class TResolver {
public:
    TResolver(const TScriptAST& script, TNameResolutionSettings settings, const TTableLookup& lookup)
        : Script(script), Settings(std::move(settings)), Lookup(lookup)
    {}

    // Apply pragmas in statement order, but start each top-level query with no
    // outer row scope or inherited CTEs. Publish names only after the whole script
    // has resolved successfully.
    std::unique_ptr<TResolvedNames> Run() {
        bool declarationsAllowed = true;
        for (const auto& statement : Script.Statements) {
            if (const auto* pragma = std::get_if<TPragmaStatement>(&statement.Value)) {
                Pragma(*pragma);
            } else if (const auto* binding = std::get_if<TNamedBinding>(&statement.Value)) {
                declarationsAllowed = false;
                Define(*binding);
            } else if (const auto* declaration = std::get_if<TDeclareStatement>(&statement.Value)) {
                const auto name = ParameterName(declaration->Name, statement.Range);
                if (!declarationsAllowed) { Unsupported(statement.Range, "DECLARE outside the script heading"); }
                if (name == "$_") { Error(statement.Range, "Cannot use anonymous name in DECLARE statement"); }
                if (DeclaredTypes.contains(name)) {
                    const auto action = WarningPolicy.GetAction(NYql::TIssuesIds::YQL_DUPLICATE_DECLARE);
                    NYql::TIssue issue(NYql::TPosition(statement.Range.Column + 1, statement.Range.Line, Script.File),
                        "Duplicate declaration of '" + name + "' will be ignored");
                    issue.SetCode(NYql::TIssuesIds::YQL_DUPLICATE_DECLARE,
                        action == NYql::EWarningAction::ERROR ? NYql::TSeverityIds::S_ERROR : NYql::TSeverityIds::S_WARNING);
                    if (action == NYql::EWarningAction::ERROR) { throw TResolutionError{issue}; }
                    if (action != NYql::EWarningAction::DISABLE) { Result.Warnings.AddIssue(issue); }
                    continue;
                }
                DeclaredTypes[name] = &declaration->Type;
                Result.DeclarationNames[declaration] = name;
            } else if (const auto* write = std::get_if<TWriteStatement>(&statement.Value)) {
                declarationsAllowed = false;
                auto scope = Source(*write->Target, {}, nullptr);
                auto& columns = Result.WriteColumns[write];
                for (const auto& column : write->Columns) { columns.push_back(Name(column)); }
                if (write->Input) { Query(*write->Input, nullptr, {}); }
                for (const auto& row : write->Rows) {
                    for (const auto& value : row) { Expression(*value, {}, {}, {}); }
                }
                auto& returning = Result.ReturningColumns[write];
                for (const auto& column : write->Returning) { returning.push_back(Name(column)); }
                if (write->ReturningAll) {
                    for (const auto& column : Result.Tables.at(write->Target.get())->Columns) {
                        if (!column.System) { returning.push_back(column.Name); }
                    }
                }
                if (write->Where) { Expression(*write->Where, scope, {}, {}); }
                for (const auto& assignment : write->Assignments) {
                    columns.push_back(Name(*assignment.Alias));
                    Expression(*assignment.Expression, scope, {}, {});
                }
            } else {
                declarationsAllowed = false;
                Query(*std::get<TQueryStatement>(statement.Value).Query, nullptr, {});
            }
        }
        return std::make_unique<TResolvedNames>(std::move(Result));
    }

    TVector<std::pair<TString, TString>> CollectTables(TProviderPragmas& pragmas) {
        for (const auto& statement : Script.Statements) {
            if (const auto* pragma = std::get_if<TPragmaStatement>(&statement.Value)) {
                Pragma(*pragma);
            } else if (const auto* binding = std::get_if<TNamedBinding>(&statement.Value)) {
                CollectExpression(*binding->Value, {});
            } else if (const auto* write = std::get_if<TWriteStatement>(&statement.Value)) {
                CollectSource(*write->Target, {});
                if (write->Input) { CollectQuery(*write->Input, {}); }
                for (const auto& row : write->Rows) {
                    for (const auto& value : row) { CollectExpression(*value, {}); }
                }
                if (write->Where) { CollectExpression(*write->Where, {}); }
                for (const auto& assignment : write->Assignments) { CollectExpression(*assignment.Expression, {}); }
            } else if (std::holds_alternative<TDeclareStatement>(statement.Value)) {
                continue;
            } else {
                CollectQuery(*std::get<TQueryStatement>(statement.Value).Query, {});
            }
        }
        pragmas = std::move(Result.ProviderPragmas);
        return std::move(TableReferences);
    }

private:
    std::pair<TString, TString> TablePath(const TTable& table) const {
        const auto cluster = table.Cluster ? Name(*table.Cluster) : Settings.DefaultCluster;
        TString path = Name(table.Name);
        if (!path.StartsWith('/')) {
            const auto prefix = Settings.ClusterPathPrefixes.FindPtr(cluster);
            const TString& base = prefix ? *prefix : Settings.TablePathPrefix;
            path = base.empty() ? path : base + (base.EndsWith('/') ? "" : "/") + path;
        }
        return {cluster, path};
    }

    void CollectExpression(const TExpression& expression, const THashSet<TString>& ctes) {
        VisitScalar(expression, [&](const TExpression& node) {
            if (const auto* subquery = std::get_if<TSubquery>(&node.Value)) { CollectQuery(*subquery->Query, ctes); }
            if (const auto* exists = std::get_if<TExists>(&node.Value)) { CollectQuery(*exists->Query, ctes); }
            // Scalar traversal omits callable targets and frame bounds. Lambdas
            // cannot contain native relational queries and are checked by resolution.
            if (const auto* call = std::get_if<TCall>(&node.Value)) {
                CollectExpression(*call->Callable, ctes);
                if (call->Over) {
                    if (const auto* window = std::get_if<TWindowSpecification>(&call->Over->Value)) {
                        CollectFrame(*window, ctes);
                    }
                }
            }
            return true;
        });
    }

    void CollectFrame(const TWindowSpecification& window, const THashSet<TString>& ctes) {
        if (!window.Frame) { return; }
        if (window.Frame->Begin.Offset) { CollectExpression(*window.Frame->Begin.Offset, ctes); }
        if (window.Frame->End && window.Frame->End->Offset) { CollectExpression(*window.Frame->End->Offset, ctes); }
    }

    void CollectSource(const TSource& source, const THashSet<TString>& ctes) {
        if (!source.Hints.empty()) { Unsupported(source.Range, "table hints that may change the schema"); }
        if (const auto* table = std::get_if<TTable>(&source.Value)) {
            if (table->Anonymous || table->Provider || (table->Binding && table->Cluster)) {
                Unsupported(source.Range, "anonymous, provider-qualified or cluster-qualified bound tables");
            }
            // Named queries were visited at their definition, before subsequent
            // path pragmas. A qualified table name never denotes a local CTE.
            if (!table->Binding && (table->Cluster || !ctes.contains(Name(table->Name)))) {
                auto key = TablePath(*table);
                if (SeenTables.insert(key).second) { TableReferences.push_back(std::move(key)); }
            }
        } else if (const auto* join = std::get_if<TJoin>(&source.Value)) {
            if (join->Natural) { Unsupported(source.Range, "NATURAL column merging"); }
            CollectSource(*join->Left, ctes);
            CollectSource(*join->Right, ctes);
            if (join->On) { CollectExpression(*join->On, ctes); }
        } else if (const auto* expression = std::get_if<TExpressionSource>(&source.Value)) {
            CollectExpression(*expression->Expression, ctes);
        } else {
            CollectQuery(*std::get<TDerivedTable>(source.Value).Query, ctes);
        }
        if (source.Sampling) {
            CollectExpression(*source.Sampling->Rate, ctes);
            if (source.Sampling->Seed) { CollectExpression(*source.Sampling->Seed, ctes); }
        }
    }

    void CollectGroup(const TGroupingElement& group, const THashSet<TString>& ctes) {
        if (group.Expression.Expression) { CollectExpression(*group.Expression.Expression, ctes); }
        for (const auto& child : group.Elements) { CollectGroup(child, ctes); }
    }

    void CollectQuery(const TQuery& query, THashSet<TString> ctes) {
        for (const auto& cte : query.With) {
            if (cte.Recursive) { Unsupported(cte.Name.Range, "recursive CTEs"); }
            CollectQuery(*cte.Query, ctes);
            ctes.insert(Name(cte.Name));
        }
        if (const auto* select = std::get_if<TSelect>(&query.Body)) {
            if (select->From) { CollectSource(*select->From, ctes); }
            if (select->Where) { CollectExpression(*select->Where, ctes); }
            for (const auto& group : select->GroupBy) { CollectGroup(group, ctes); }
            for (const auto& window : select->Windows) {
                for (const auto& key : window.Specification.PartitionBy) { CollectExpression(*key.Expression, ctes); }
                for (const auto& key : window.Specification.OrderBy) { CollectExpression(*key.Expression, ctes); }
                CollectFrame(window.Specification, ctes);
            }
            for (const auto& column : select->Columns) { CollectExpression(*column.Expression, ctes); }
            if (select->Having) { CollectExpression(*select->Having, ctes); }
            for (const auto& sort : select->OrderBy) { CollectExpression(*sort.Expression, ctes); }
        } else {
            const auto& set = std::get<TSetOperation>(query.Body);
            CollectQuery(*set.Left, ctes);
            CollectQuery(*set.Right, ctes);
        }
        for (const auto& sort : query.OrderBy) { CollectExpression(*sort.Expression, ctes); }
        if (query.Limit) { CollectExpression(*query.Limit, ctes); }
        if (query.Offset) { CollectExpression(*query.Offset, ctes); }
    }

    TString ParameterName(const TParameter& parameter, const TSourceRange& range) const {
        return "$" + Decode(parameter.Spelling.substr(1), range);
    }

    void Define(const TNamedBinding& binding) {
        // Resolve the RHS before publishing the name. A reassignment captures
        // the preceding definition; it cannot create a recursive binding.
        Expression(*binding.Value, {}, {}, {});
        Result.Definitions[&binding.Name] = binding.Value.get();
        if (const auto* query = std::get_if<TSubquery>(&binding.Value->Value)) {
            Result.NamedQueries[&binding.Name] = query->Query.get();
        } else if (const auto* reference = Result.BindingReferences.FindPtr(binding.Value.get())) {
            if (const auto* query = Result.NamedQueries.FindPtr(*reference)) {
                Result.NamedQueries[&binding.Name] = *query;
            }
        }
        NamedValues[ParameterName(binding.Name, binding.Range)] = &binding.Name;
    }

    [[noreturn]] void Error(const TSourceRange& range, const TString& message) const {
        throw TResolutionError{NYql::TIssue(NYql::TPosition(range.Column + 1, range.Line, Script.File),
            TStringBuilder() << "New YQL name resolution: " << message)};
    }

    [[noreturn]] void Unsupported(const TSourceRange& range, TStringBuf feature) const {
        ythrow TNewYqlParserFallback() << "New YQL name resolution does not support " << feature
            << " at " << Script.File << ":" << range.Line << ":" << range.Column + 1;
    }

    // Decode quoted spelling using the selected dialect without case folding.
    // Identifier case remains significant after escaping has been removed.
    TString Decode(const TString& text, const TSourceRange& range) const {
        if (auto content = TryDecodeMultilineString(text)) {
            return std::move(*content);
        }
        if (text.empty() || (text[0] != '`' && text[0] != '\'' && text[0] != '"')) {
            return text;
        }
        const char quote = text[0];
        if (text.size() < 2 || text.back() != quote) {
            Unsupported(range, "suffixed quoted names");
        }
        TString result;
        if (Script.AnsiLexer && quote != '`') {
            for (size_t i = 1; i + 1 < text.size(); ++i) {
                result += text[i];
                if (text[i] == quote && i + 2 < text.size() && text[i + 1] == quote) {
                    ++i;
                }
            }
        } else {
            TStringOutput output(result);
            size_t read = 0;
            const TStringBuf atom(text.data() + 1, text.size() - 1);
            if (NYql::UnescapeArbitraryAtom(atom, quote, &output, &read) != NYql::EUnescapeResult::OK
                || read != atom.size()) {
                Error(range, "Invalid escape in identifier");
            }
        }
        return result;
    }

    TString Name(const TIdentifier& identifier) const {
        return Decode(identifier.Spelling, identifier.Range);
    }

    // Provider pragmas are decoded here and validated by the existing providers.
    // Translator pragmas still need explicit binding and typing support.
    void Pragma(const TPragmaStatement& pragma) {
        if (pragma.Namespace && (AsciiEqualsIgnoreCase(Name(*pragma.Namespace), "ydb")
            || AsciiEqualsIgnoreCase(Name(*pragma.Namespace), "kikimr")
            || AsciiEqualsIgnoreCase(Name(*pragma.Namespace), "config"))) {
            TString name = Name(pragma.Name);
            if (const auto error = NYql::NormalizeName(
                NYql::TPosition(pragma.Name.Range.Column + 1, pragma.Name.Range.Line, Script.File), name)) {
                Error(pragma.Name.Range, error->GetMessage());
            }
            const bool config = AsciiEqualsIgnoreCase(Name(*pragma.Namespace), "config");
            if ((config && name != "flags") || (!config && (name == "flags" || name == "auth"))) {
                Unsupported(pragma.Name.Range, "this provider configuration command");
            }
            TProviderPragma decoded{config ? "config" : "kikimr", name, {}, false};
            for (const auto& argument : pragma.Values) {
                if (std::holds_alternative<TParameter>(argument.Value)) {
                    Unsupported(argument.Range, "dynamic provider pragma values");
                } else if (const auto* literal = std::get_if<TLiteral>(&argument.Value);
                    literal && literal->Kind == ELiteralKind::String) {
                    decoded.Values.push_back(Decode(literal->Spelling, argument.Range));
                } else if (const auto* identifier = std::get_if<TIdentifier>(&argument.Value);
                    identifier && AsciiEqualsIgnoreCase(identifier->Spelling, "default")) {
                    decoded.Default = true;
                } else {
                    Error(argument.Range, "Expected string, named parameter or 'default' keyword as pragma value for pragma: " + Name(pragma.Name));
                }
            }
            if (config && (decoded.Default || decoded.Values.empty())) {
                Error(pragma.Name.Range, "Expected at least one value in the pragma");
            }
            if (!config && decoded.Values.size() > 1) {
                Error(pragma.Name.Range, "Expected at most one value in the pragma");
            }
            if (!config && !decoded.Default && decoded.Values.empty()) {
                decoded.Values.emplace_back();
            }
            Result.ProviderPragmas.emplace(&pragma, std::move(decoded));
            return;
        }
        if (!pragma.Namespace) {
            auto name = to_lower(Name(pragma.Name));
            static const THashMap<TString, TString> flags = {
                {"orderedcolumns", "OrderedColumns"}, {"disableorderedcolumns", "DisableOrderedColumns"},
                {"useblocks", "UseBlocks"}, {"disableuseblocks", "DisableUseBlocks"}};
            if (const auto* flag = flags.FindPtr(name)) {
                // Like the legacy translator, OrderedColumns and its Disable form
                // are flags even when a value is supplied (e.g. OrderedColumns='true').
                if (name != "orderedcolumns" && name != "disableorderedcolumns"
                    && pragma.ValueForm != EPragmaValueForm::None) {
                    Error(pragma.Name.Range, "Expected no pragma arguments");
                }
                for (const auto& argument : pragma.Values) {
                    if (std::holds_alternative<TParameter>(argument.Value)) {
                        Unsupported(argument.Range, "dynamic flag pragma values");
                    }
                }
                Result.ProviderPragmas.emplace(&pragma, TProviderPragma{"config", "flags", {*flag}, false});
                return;
            }
            if (name == "warning") {
                if (pragma.Values.size() != 2) { Error(pragma.Name.Range, "Warning pragma requires action and issue code"); }
                TVector<TString> values;
                for (const auto& argument : pragma.Values) {
                    const auto* literal = std::get_if<TLiteral>(&argument.Value);
                    if (!literal || literal->Kind != ELiteralKind::String) { Error(argument.Range, "Expected literal warning policy"); }
                    values.push_back(Decode(literal->Spelling, argument.Range));
                }
                NYql::TWarningRule rule;
                TString error;
                if (NYql::TWarningRule::ParseFrom(values[1], values[0], rule, error) != NYql::TWarningRule::EParseResult::PARSE_OK) {
                    Error(pragma.Name.Range, error);
                }
                WarningPolicy.AddRule(rule);
                Result.ProviderPragmas.emplace(&pragma, TProviderPragma{"config", "flags", {"Warning", values[1], values[0]}, false});
                return;
            }
            static const THashSet<TString> switches = {"ansiinforemptyornullableitemscollections", "ansilike",
                "optimizesimpleilike", "unicodeliterals", "flexibletypes"};
            bool enabled = true;
            if (name.StartsWith("disable")) { enabled = false; name = name.substr(7); }
            if (switches.contains(name)) {
                if (pragma.ValueForm != EPragmaValueForm::None) { Error(pragma.Name.Range, "Expected no pragma arguments"); }
                Result.ExpressionPragmas.emplace(&pragma, std::make_pair(name, enabled));
                return;
            }
            if (name == "classicdivision" || name == "checkedops") {
                const auto* literal = pragma.Values.size() == 1 ? std::get_if<TLiteral>(&pragma.Values[0].Value) : nullptr;
                if (!literal || literal->Kind != ELiteralKind::String
                    || !TryFromString(Decode(literal->Spelling, pragma.Values[0].Range), enabled)) {
                    Error(pragma.Name.Range, "Expected one boolean string pragma argument");
                }
                Result.ExpressionPragmas.emplace(&pragma, std::make_pair(name, enabled));
                return;
            }
        }
        if (!pragma.Namespace && AsciiEqualsIgnoreCase(Name(pragma.Name), "YqlSelect")) {
            const auto* value = pragma.Values.size() == 1 ? std::get_if<TLiteral>(&pragma.Values[0].Value) : nullptr;
            if (!value || value->Kind != ELiteralKind::String) {
                Unsupported(pragma.Name.Range, "non-literal YqlSelect pragma");
            }
            const auto mode = Decode(value->Spelling, pragma.Values[0].Range);
            if (mode != "force" && mode != "auto") {
                // Explicit disable and malformed values retain legacy behavior.
                Unsupported(pragma.Name.Range, "this YqlSelect mode");
            }
            return;
        }
        if (!pragma.Namespace && AsciiEqualsIgnoreCase(Name(pragma.Name), "YqlSelectAllowUnnamedGroupByExpr")
            && pragma.ValueForm == EPragmaValueForm::None) {
            return;
        }
        // Benchmark preambles explicitly enable comma joins. The AST already
        // represents these as Cross joins, which have the same column scope as
        // explicit CROSS JOIN. Other forms/settings must still request fallback.
        if (!pragma.Namespace && AsciiEqualsIgnoreCase(Name(pragma.Name), "AnsiImplicitCrossJoin")
            && pragma.ValueForm == EPragmaValueForm::None) {
            return;
        }
        if (pragma.Namespace || !AsciiEqualsIgnoreCase(Name(pragma.Name), "TablePathPrefix")
            || pragma.Values.size() != 1) {
            Unsupported(pragma.Name.Range, "this pragma's binding rules");
        }
        const auto* value = std::get_if<TLiteral>(&pragma.Values[0].Value);
        if (!value || value->Kind != ELiteralKind::String) {
            Unsupported(pragma.Name.Range, "dynamic table path prefixes");
        }
        Settings.TablePathPrefix = Decode(value->Spelling, pragma.Values[0].Range);
    }

    // Append-only allocation keeps IDs stable as nested scopes add columns.
    // Never use a catalog column ID here: the same stored column can occur twice.
    TColumnId AddColumn(TResolvedColumn column) {
        const auto id = Result.Columns.size();
        Result.Columns.push_back(std::move(column));
        return id;
    }

    // Search one scope at a time: ambiguity is local to the nearest matching
    // scope. Qualified lookup must stop at a local relation declaration, even
    // when that relation lacks the field, to prevent accidental outer binding.
    TColumnId FindColumn(const TScope& scope, const TString& name, const TString& qualifier,
        const TSourceRange& range) const
    {
        for (const TScope* current = &scope; current; current = current->Parent) {
            std::optional<TColumnId> match;
            for (const auto& column : current->Columns) {
                if (qualifier.empty() && !column.Unqualified) { continue; }
                if (Result.Columns[column.Id].Name == name && (qualifier.empty() || column.Qualifier == qualifier)) {
                    if (match) {
                        Error(range, TStringBuilder() << "Ambiguous column '" << name << "'");
                    }
                    match = column.Id;
                }
            }
            if (match) {
                return *match;
            }
            // A local relation shadows an outer relation even if this column
            // does not exist locally. Never bind it to the outer table.
            if (!qualifier.empty() && current->Relations.contains(qualifier)) {
                Error(range, TStringBuilder() << "Unknown column '" << qualifier << "." << name << "'");
            }
        }
        Error(range, TStringBuilder() << "Unknown column '" << (qualifier.empty() ? TString() : qualifier + ".") << name << "'");
    }

    bool HasRelation(const TScope& scope, const TString& name) const {
        for (const TScope* current = &scope; current; current = current->Parent) {
            if (current->Relations.contains(name)) {
                return true;
            }
        }
        return false;
    }

    // The ANSI lexer can deliver a double-quoted identifier through the literal
    // grammar alternative. Classify it as a name before ordinary literal handling.
    std::optional<TString> ExpressionName(const TExpression& expression) const {
        if (const auto* name = std::get_if<TName>(&expression.Value); name && !name->Module) {
            return Name(name->Name);
        }
        // The grammar shares STRING_VALUE between strings and ANSI quoted
        // identifiers; their interpretation is a semantic binding decision.
        if (const auto* literal = std::get_if<TLiteral>(&expression.Value);
            literal && literal->Kind == ELiteralKind::String && Script.AnsiLexer && literal->Spelling.StartsWith('"')) {
            return Decode(literal->Spelling, expression.Range);
        }
        return {};
    }

    // Resolve partition/order expressions in the row scope, but frame offsets
    // in an empty row scope. Binding a window reference here does not implement
    // window evaluation; the type/lowering phases still gate that support.
    void Window(const TWindowSpecification& window, const TScope& scope, const TCtes& ctes,
        const TWindows& windows)
    {
        if (window.BaseWindow && !windows.contains(Name(*window.BaseWindow))) {
            Error(window.BaseWindow->Range, TStringBuilder() << "Unknown window '" << Name(*window.BaseWindow) << "'");
        }
        for (const auto& partition : window.PartitionBy) {
            if (partition.Alias) {
                Unsupported(partition.Alias->Range, "window partition aliases");
            }
            Expression(*partition.Expression, scope, ctes, windows);
        }
        for (const auto& sort : window.OrderBy) {
            Expression(*sort.Expression, scope, ctes, windows);
        }
        if (window.Frame) {
            const TScope empty;
            if (window.Frame->Begin.Offset) {
                Expression(*window.Frame->Begin.Offset, empty, ctes, windows);
            }
            if (window.Frame->End && window.Frame->End->Offset) {
                Expression(*window.Frame->End->Offset, empty, ctes, windows);
            }
        }
    }

    // Record bindings against the complete AST expression. In particular a.b
    // can be one qualified column reference, not two independently bound names.
    // Subqueries receive this scope for correlation; callable names do not.
    void Expression(const TExpression& expression, const TScope& scope, const TCtes& ctes,
        const TWindows& windows)
    {
        const auto visit = [&](const TExpressionPtr& child) {
            if (child) {
                Expression(*child, scope, ctes, windows);
            }
        };
        std::visit([&](const auto& value) {
            using T = std::decay_t<decltype(value)>;
            if constexpr (std::is_same_v<T, TName>) {
                if (value.Module) {
                    return; // A callable value is resolved by the UDF registry.
                }
                Result.ColumnReferences[&expression] = FindColumn(scope, Name(value.Name), {}, expression.Range);
            } else if constexpr (std::is_same_v<T, TMember>) {
                const auto object = ExpressionName(*value.Object);
                if (object && HasRelation(scope, *object)) {
                    Result.ColumnReferences[&expression] = FindColumn(scope, Name(value.Member), *object, expression.Range);
                } else {
                    visit(value.Object);
                    // Scalar struct access is validated by shared type annotation.
                }
            } else if constexpr (std::is_same_v<T, TCall>) {
                if (IsCall(value, "tablerow")) {
                    if (value.Over || value.Filter || value.Quantifier != ESetQuantifier::Default
                        || value.NullTreatment != ENullTreatment::Default) {
                        Unsupported(expression.Range, "TableRow with aggregate or window modifiers");
                    }
                    if (!value.Arguments.empty() || value.StarArgument) {
                        Error(expression.Range, "TableRow requires exactly 0 arguments");
                    }
                    if (scope.Columns.empty()) {
                        Error(expression.Range, "TableRow requires data source");
                    }
                    Result.TableRowColumns[&expression] = ExpandColumns(expression, scope, {});
                    return;
                }
                if (const auto* name = std::get_if<TName>(&value.Callable->Value); name && !name->Module) {
                    static const THashSet<TString> typeConstructors = {"datatype", "optionaltype", "listtype",
                        "dicttype", "tupletype", "structtype", "varianttype", "callabletype", "resourcetype",
                        "taggedtype", "streamtype", "flowtype", "voidtype", "nulltype", "emptylisttype", "emptydicttype"};
                    if (typeConstructors.contains(to_lower(Name(name->Name)))) {
                        for (const auto& argument : value.Arguments) {
                            if (const auto* type = std::get_if<TName>(&argument.Expression->Value); type && !type->Module) {
                                Result.TypeReferences.insert(argument.Expression.get());
                            } else {
                                visit(argument.Expression);
                            }
                        }
                        return;
                    }
                }
                // Function names are not column references. Function overload
                // and parameter type resolution belong to expression lowering.
                if (!std::holds_alternative<TName>(value.Callable->Value) && !ExpressionName(*value.Callable)) {
                    // A named or inline lambda is a value in the lexical scope,
                    // so its target must be bound just like an ordinary argument.
                    visit(value.Callable);
                }
                for (const auto& argument : value.Arguments) {
                    visit(argument.Expression);
                }
                visit(value.Filter);
                if (value.Over) {
                    if (const auto* name = std::get_if<TIdentifier>(&value.Over->Value)) {
                        const auto it = windows.find(Name(*name));
                        if (it == windows.end()) {
                            Error(name->Range, TStringBuilder() << "Unknown window '" << Name(*name) << "'");
                        }
                        Result.WindowReferences[&*value.Over] = it->second;
                    } else {
                        Window(std::get<TWindowSpecification>(value.Over->Value), scope, ctes, windows);
                    }
                }
            } else if constexpr (std::is_same_v<T, TUnary>) {
                visit(value.Operand);
            } else if constexpr (std::is_same_v<T, TBinary>) {
                visit(value.Left); visit(value.Right);
            } else if constexpr (std::is_same_v<T, TIndex>) {
                visit(value.Object); visit(value.Index);
            } else if constexpr (std::is_same_v<T, TTuple>) {
                for (const auto& item : value.Elements) { visit(item.Expression); }
            } else if constexpr (std::is_same_v<T, TList>) {
                for (const auto& item : value.Elements) { visit(item); }
            } else if constexpr (std::is_same_v<T, TCase>) {
                visit(value.Operand); visit(value.Else);
                for (const auto& branch : value.Branches) { visit(branch.When); visit(branch.Then); }
            } else if constexpr (std::is_same_v<T, TCast>) {
                visit(value.Value);
                VisitTypeExpressions(value.Type, visit);
            } else if constexpr (std::is_same_v<T, TSubquery> || std::is_same_v<T, TExists>) {
                if (LambdaDepth) { Unsupported(expression.Range, "relational queries inside scalar lambdas"); }
                Query(*value.Query, &scope, ctes);
            } else if constexpr (std::is_same_v<T, TLambda>) {
                auto outer = NamedValues;
                ++LambdaDepth;
                Y_DEFER { NamedValues = std::move(outer); --LambdaDepth; };
                THashSet<TString> parameters;
                for (const auto& parameter : value.Parameters) {
                    const auto name = ParameterName(parameter, expression.Range);
                    if (!parameters.insert(name).second) {
                        Error(expression.Range, TStringBuilder() << "Duplicate lambda parameter '" << name << "'");
                    }
                    NamedValues[name] = &parameter;
                }
                // Lambda locals have the same sequential binding rules as the
                // preamble. No implicit row scope is captured by a scalar lambda.
                for (const auto& binding : value.Bindings) { Define(binding); }
                Expression(*value.Body, {}, {}, {});
            } else if constexpr (std::is_same_v<T, TBetween>) {
                visit(value.Value); visit(value.Lower); visit(value.Upper);
            } else if constexpr (std::is_same_v<T, TIn>) {
                visit(value.Value); visit(value.Collection);
            } else if constexpr (std::is_same_v<T, TPatternMatch>) {
                visit(value.Value); visit(value.Pattern); visit(value.Escape);
            } else if constexpr (std::is_same_v<T, TJson>) {
                visit(value.Input);
                for (const auto& variable : value.Variables) { visit(variable.Expression); }
                for (const auto& handler : value.Handlers) { visit(handler.Value); }
                if (value.Returning) { VisitTypeExpressions(*value.Returning, visit); }
            } else if constexpr (std::is_same_v<T, TStar>) {
                Unsupported(expression.Range, "stars outside projections");
            } else if constexpr (std::is_same_v<T, TLiteral>) {
                if (auto name = ExpressionName(expression)) {
                    Result.ColumnReferences[&expression] = FindColumn(scope, *name, {}, expression.Range);
                }
            } else {
                static_assert(std::is_same_v<T, TParameter>);
                if (const auto* binding = NamedValues.FindPtr(ParameterName(value, expression.Range))) {
                    Result.BindingReferences[&expression] = *binding;
                }
            }
        }, expression.Value);
    }

    const TExpression& BoundValue(const TExpression& expression) const {
        const auto* binding = Result.BindingReferences.FindPtr(&expression);
        const auto* definition = binding ? Result.Definitions.FindPtr(*binding) : nullptr;
        // Definitions only capture preceding bindings, so following these
        // identities cannot introduce a cycle or observe a later reassignment.
        return definition ? BoundValue(**definition) : expression;
    }

    bool IsCall(const TCall& call, TStringBuf name) const {
        const auto* target = std::get_if<TName>(&call.Callable->Value);
        if (!target || target->Module) { return false; }
        auto spelling = Name(target->Name);
        return !NYql::NormalizeName(NYql::TPosition(), spelling) && AsciiEqualsIgnoreCase(spelling, name);
    }

    TVector<TString> StructFields(const TExpression& expression) const {
        const auto& value = BoundValue(expression);
        const auto* call = std::get_if<TCall>(&value.Value);
        if (!call || !IsCall(*call, "AsStruct")) {
            Unsupported(value.Range, "AS_TABLE computed struct fields");
        }
        TVector<TString> fields;
        THashSet<TString> seen;
        for (const auto& member : call->Arguments) {
            if (!member.Alias) { Error(value.Range, "AsStruct requires all arguments to be named"); }
            auto name = Name(*member.Alias);
            if (!seen.insert(name).second) { Error(member.Alias->Range, "Duplicate struct member '" + name + "'"); }
            fields.push_back(std::move(name));
        }
        // AsStruct's annotated type orders its members by name. AS_TABLE
        // column aliases and star expansion must use that same order.
        std::sort(fields.begin(), fields.end());
        return fields;
    }

    // Discover names only when constructors determine the complete row shape.
    // The ordinary scalar annotator still validates the list, mapper and field
    // types, including an empty mapped list. Never guess a schema from a value
    // or from the columns referenced by the surrounding SELECT.
    TVector<TString> ListFields(const TExpression& expression) const {
        const auto& value = BoundValue(expression);
        const auto* call = std::get_if<TCall>(&value.Value);
        if (call && IsCall(*call, "ListMap") && call->Arguments.size() == 2) {
            const auto& mapper = BoundValue(*call->Arguments[1].Expression);
            if (const auto* lambda = std::get_if<TLambda>(&mapper.Value)) {
                return StructFields(*lambda->Body);
            }
        }
        TVector<TString> fields;
        bool first = true;
        const auto addRow = [&](const TExpression& row) {
            auto names = StructFields(row);
            if (first) {
                fields = std::move(names);
                first = false;
            } else if (names != fields) {
                Unsupported(value.Range, "AS_TABLE lists with different struct fields");
            }
        };
        if (const auto* list = std::get_if<TList>(&value.Value)) {
            for (const auto& row : list->Elements) { addRow(*row); }
        } else if (call && (IsCall(*call, "AsList") || IsCall(*call, "AsListStrict"))) {
            for (const auto& row : call->Arguments) { addRow(*row.Expression); }
        }
        if (first) { Unsupported(value.Range, "AS_TABLE schema inference without DECLARE"); }
        return fields;
    }

    // Resolve both inputs before ON so the condition can reference either side.
    // Only after binding ON is the visible scope narrowed for SEMI/ONLY joins.
    // USING retains qualified input keys and exposes a separate merged key.
    TScope Source(const TSource& source, const TCtes& ctes, const TScope* parent) {
        if (!source.Hints.empty()) {
            Unsupported(source.Range, "table hints that may change the schema");
        }
        TScope scope;
        scope.Parent = parent;
        if (const auto* join = std::get_if<TJoin>(&source.Value)) {
            if (join->Natural) { Unsupported(source.Range, "NATURAL column merging"); }
            auto left = Source(*join->Left, ctes, parent);
            auto right = Source(*join->Right, ctes, parent);
            if (!join->Using.empty()) {
                if (join->Kind == EJoinKind::Cross) { Error(source.Range, "CROSS JOIN cannot have USING"); }
                // A missing key on one side must not bind to an outer scope.
                auto localLeft = left, localRight = right;
                localLeft.Parent = localRight.Parent = nullptr;
                THashSet<TString> seen;
                for (const auto& key : join->Using) {
                    const auto name = Name(key);
                    if (!seen.insert(name).second) { Error(key.Range, "Duplicate USING column '" + name + "'"); }
                    const auto l = FindColumn(localLeft, name, {}, key.Range);
                    const auto r = FindColumn(localRight, name, {}, key.Range);
                    const auto output = AddColumn({name, &source, {}, {}, nullptr, {},
                        Result.Columns[l].System && Result.Columns[r].System});
                    Result.JoinUsing[&source].push_back({l, r, output});
                }
            }
            scope = left;
            for (const auto& relation : right.Relations) {
                if (!scope.Relations.insert(relation).second) {
                    Error(source.Range, TStringBuilder() << "Duplicate table alias '" << relation << "'");
                }
            }
            scope.Columns.insert(scope.Columns.end(), right.Columns.begin(), right.Columns.end());
            for (const auto& [name, keys] : right.SameJoinKeys) {
                scope.SameJoinKeys[name].insert(keys.begin(), keys.end());
            }
            if (join->On) {
                Expression(*join->On, scope, ctes, {});
                const auto onSide = [](TColumnId id, const TScope& side) {
                    return std::any_of(side.Columns.begin(), side.Columns.end(), [&](const auto& column) { return column.Id == id; });
                };
                const auto sameKeys = [&](const auto& self, const TExpression& expression) -> void {
                    const auto* binary = std::get_if<TBinary>(&expression.Value);
                    if (!binary) { return; }
                    if (binary->Op == EBinaryOp::And) {
                        self(self, *binary->Left); self(self, *binary->Right);
                    } else if (binary->Op == EBinaryOp::Equal) {
                        const auto* a = Result.ColumnReferences.FindPtr(binary->Left.get());
                        const auto* b = Result.ColumnReferences.FindPtr(binary->Right.get());
                        if (a && b && Result.Columns[*a].Name == Result.Columns[*b].Name
                            && ((onSide(*a, left) && onSide(*b, right)) || (onSide(*a, right) && onSide(*b, left)))) {
                            auto& keys = scope.SameJoinKeys[Result.Columns[*a].Name];
                            keys.insert(*a); keys.insert(*b);
                        }
                    }
                };
                sameKeys(sameKeys, *join->On);
            }
            if (join->Kind == EJoinKind::LeftSemi || join->Kind == EJoinKind::LeftOnly) {
                scope = std::move(left);
            } else if (join->Kind == EJoinKind::RightSemi || join->Kind == EJoinKind::RightOnly) {
                scope = std::move(right);
            }
            if (const auto* keys = Result.JoinUsing.FindPtr(&source)) {
                TVector<TVisibleColumn> columns;
                THashSet<TColumnId> emitted;
                for (auto column : scope.Columns) {
                    for (const auto& key : *keys) {
                        if (column.Id != key.Left && column.Id != key.Right) { continue; }
                        if (emitted.insert(key.Output).second) { columns.push_back({key.Output, {}}); }
                        column.Unqualified = false;
                    }
                    columns.push_back(std::move(column));
                }
                scope.Columns = std::move(columns);
            }
            return scope;
        }

        TString qualifier;
        TVector<TColumnId> inputs;
        if (const auto* table = std::get_if<TTable>(&source.Value)) {
            if (table->Anonymous || table->Provider || (table->Binding && table->Cluster)) {
                Unsupported(source.Range, "anonymous, provider-qualified or cluster-qualified bound tables");
            }
            const auto name = Name(table->Name);
            qualifier = name;
            const auto cte = ctes.find(name);
            if (table->Binding) {
                const auto key = ParameterName(TParameter{table->Name.Spelling}, source.Range);
                const auto* binding = NamedValues.FindPtr(key);
                if (!binding) { Error(source.Range, TStringBuilder() << "Unknown named source '" << key << "'"); }
                const auto* query = Result.NamedQueries.FindPtr(*binding);
                if (!query) { Unsupported(source.Range, "non-query named sources"); }
                // The producer was resolved at its definition, with that point's
                // settings and lexical captures. Each source still gets fresh
                // visible IDs below, just like a WITH CTE or derived table.
                Result.NamedSources[&source] = *query;
                inputs = Result.QueryOutputs.at(*query);
                qualifier = key.substr(1);
            } else if (!table->Cluster && cte != ctes.end()) {
                Result.CteSources[&source] = cte->second.Query;
                inputs = cte->second.Columns;
            } else {
                const auto [cluster, path] = TablePath(*table);
                // Path aliases and normalization must be resolved by the catalog.
                auto metadata = Lookup(cluster, path);
                if (!metadata) {
                    Error(table->Name.Range, TStringBuilder() << "Table '" << cluster << "." << path << "' does not exist");
                }
                Result.Tables[&source] = metadata;
                // Views have catalog identity but their output schema belongs to
                // expansion of the stored query, not Metadata.Columns. Until
                // that execution path is native, preserve provider expansion.
                if (metadata->Kind == ETableKind::View) {
                    Unsupported(source.Range, "SQL view expansion");
                }
                for (const auto& column : metadata->Columns) {
                    inputs.push_back(AddColumn({column.Name, &source, metadata, column.Id, nullptr, {}, column.System}));
                }
            }
        } else if (const auto* expression = std::get_if<TExpressionSource>(&source.Value)) {
            Expression(*expression->Expression, {}, ctes, {});
            const auto* parameter = std::get_if<TParameter>(&expression->Expression->Value);
            const bool computed = !parameter || Result.BindingReferences.contains(expression->Expression.get());
            const auto parameterName = computed ? TString() : ParameterName(*parameter, expression->Expression->Range);
            if (computed) {
                for (const auto& name : ListFields(*expression->Expression)) {
                    inputs.push_back(AddColumn({name, &source, {}, {}, nullptr, {}}));
                }
            } else if (const auto* declared = DeclaredTypes.FindPtr(parameterName)) {
                if (!AsciiEqualsIgnoreCase((*declared)->Name.Spelling, "List")
                    || (*declared)->OptionalDepth || (*declared)->Arguments.size() != 1) {
                    Unsupported(source.Range, "AS_TABLE without a declared list type");
                }
                const auto& row = (*declared)->Arguments.front();
                if (!AsciiEqualsIgnoreCase(row.Name.Spelling, "Struct") || row.OptionalDepth) {
                    Error(source.Range, "AS_TABLE expects a list of structs");
                }
                for (const auto& member : row.Members) {
                    Y_ENSURE(member.Name);
                    const auto& tag = *member.Name;
                    TString name;
                    if (const auto* id = std::get_if<TIdentifier>(&tag.Value)) { name = Name(*id); }
                    else if (const auto* literal = std::get_if<TLiteral>(&tag.Value)) { name = Decode(literal->Spelling, tag.Range); }
                    else { Unsupported(tag.Range, "bound struct field names"); }
                    inputs.push_back(AddColumn({name, &source, {}, {}, nullptr, {}}));
                }
            } else if (const auto* external = Settings.Parameters.FindPtr(parameterName)) {
                // The SDK supplies a complete schema even for an empty list.
                // Use it only when no SQL declaration or local binding overrides it.
                const auto* type = *external;
                if (type->GetKind() != NYql::ETypeAnnotationKind::List) {
                    // The legacy ToList path also accepts optional and tuple
                    // inputs. Keep its conversions and diagnostics on fallback.
                    Unsupported(source.Range, "AS_TABLE with a non-list SDK parameter");
                }
                const auto* row = type->Cast<NYql::TListExprType>()->GetItemType();
                if (row->GetKind() != NYql::ETypeAnnotationKind::Struct) {
                    Error(source.Range, "AS_TABLE expects a list of structs");
                }
                for (const auto* member : row->Cast<NYql::TStructExprType>()->GetItems()) {
                    inputs.push_back(AddColumn({TString(member->GetName()), &source, {}, {}, nullptr, {}}));
                }
            } else {
                Unsupported(source.Range, "AS_TABLE without a declared list type");
            }
        } else {
            // Derived tables are not LATERAL: they inherit CTEs but no enclosing row
            // scope. Scalar subqueries use a different path that permits correlation.
            inputs = Query(*std::get<TDerivedTable>(source.Value).Query, nullptr, ctes);
        }
        if (source.Alias) {
            qualifier = Name(*source.Alias);
        }
        if (!qualifier.empty()) {
            scope.Relations.insert(qualifier);
        }
        // A full list can rename stored columns, including an explicit row ID.
        // For base tables also accept a list covering just the visible columns.
        const size_t storedColumns = std::count_if(inputs.begin(), inputs.end(),
            [&](auto id) { return !Result.Columns[id].System; });
        const bool aliasAll = source.ColumnAliases.size() == storedColumns;
        const auto takesAlias = [&](const TResolvedColumn& column) {
            return (aliasAll || !column.Table) ? !column.System : !IsHiddenFromStar(column);
        };
        if (!source.ColumnAliases.empty() && !aliasAll) {
            const size_t visibleColumns = std::count_if(inputs.begin(), inputs.end(),
                [&](auto id) { return takesAlias(Result.Columns[id]); });
            if (source.ColumnAliases.size() != visibleColumns) {
                Error(source.Range, "Column alias count does not match source column count");
            }
        }
        size_t aliasIndex = 0;
        for (size_t i = 0; i < inputs.size(); ++i) {
            auto id = inputs[i];
            const auto& input = Result.Columns[id];
            const TString name = source.ColumnAliases.empty() || !takesAlias(input) ? input.Name : Name(source.ColumnAliases[aliasIndex++]);
            // Each derived/CTE use gets fresh visible IDs. Keep Input provenance so
            // types and later RBO bindings can follow the rename without conflating
            // independent references to the same producer.
            if (input.Source != &source || !source.ColumnAliases.empty()) {
                id = AddColumn({name, &source, {}, {}, nullptr, id, input.System});
            }
            scope.Columns.push_back({id, qualifier});
        }
        if (source.Sampling) {
            const TScope empty;
            Expression(*source.Sampling->Rate, empty, ctes, {});
            if (source.Sampling->Seed) {
                Expression(*source.Sampling->Seed, empty, ctes, {});
            }
        }
        return scope;
    }

    // Stored columns such as __ydb_row_id keep their ordinary write and default
    // semantics. The extra prefixes only affect implicit projection.
    bool IsHiddenFromStar(const TResolvedColumn& column) const {
        const auto& prefixes = Settings.ExtraSystemColumnPrefixes;
        return column.System || std::any_of(prefixes.begin(), prefixes.end(),
            [&](const TString& prefix) { return column.Name.StartsWith(prefix); });
    }

    TVector<TColumnId> ExpandColumns(const TExpression& expression, const TScope& scope, const TString& qualifier) {
        TVector<TColumnId> expansion;
        THashMap<TString, TVector<TColumnId>> byName;
        for (const auto& column : scope.Columns) {
            if (IsHiddenFromStar(Result.Columns[column.Id])) { continue; }
            if ((qualifier.empty() && column.Unqualified) || (!qualifier.empty() && qualifier == column.Qualifier)) {
                byName[Result.Columns[column.Id].Name].push_back(column.Id);
            }
        }
        THashSet<TString> emitted;
        for (const auto& column : scope.Columns) {
            if (IsHiddenFromStar(Result.Columns[column.Id])) { continue; }
            if (qualifier.empty() ? !column.Unqualified : qualifier != column.Qualifier) { continue; }
            const auto& name = Result.Columns[column.Id].Name;
            if (!emitted.insert(name).second) { continue; }
            const auto& alternatives = byName.at(name);
            if (alternatives.size() > 1 && qualifier.empty() && scope.Relations.size() > 1) {
                const auto* same = scope.SameJoinKeys.FindPtr(name);
                if (!same || !std::all_of(alternatives.begin(), alternatives.end(), [&](auto id) { return same->contains(id); })) {
                    Error(expression.Range, TStringBuilder() << "Duplicate star column '" << name << "'");
                }
                Result.StarCoalesces[&expression][column.Id] = alternatives;
            }
            expansion.push_back(column.Id);
        }
        return expansion;
    }

    void Group(const TGroupingElement& group, TScope& scope, const TCtes& ctes) {
        if (group.Expression.Expression) {
            Expression(*group.Expression.Expression, scope, ctes, {});
            if (group.Expression.Alias) {
                const auto id = AddColumn({Name(*group.Expression.Alias), nullptr, {}, {}, group.Expression.Expression.get(), {}});
                Result.GroupAliases[group.Expression.Expression.get()] = id;
                scope.Columns.push_back({id, {}});
            }
        }
        for (const auto& item : group.Elements) {
            Group(item, scope, ctes);
        }
    }

    // Copy the CTE environment so nested WITH declarations do not leak outward.
    // Publish each CTE after resolving its body; later declarations can use it,
    // but a declaration does not bind itself recursively through this path.
    TVector<TColumnId> Query(const TQuery& query, const TScope* parent, TCtes ctes) {
        THashSet<TString> localCtes;
        for (const auto& cte : query.With) {
            if (cte.Recursive) {
                Unsupported(cte.Name.Range, "recursive CTEs");
            }
            const auto name = Name(cte.Name);
            if (!localCtes.insert(name).second) {
                Error(cte.Name.Range, TStringBuilder() << "Duplicate CTE '" << name << "'");
            }
            auto columns = Query(*cte.Query, nullptr, ctes);
            if (!cte.Columns.empty()) {
                if (columns.size() != cte.Columns.size()) {
                    Error(cte.Name.Range, "CTE column alias count does not match projection");
                }
                for (size_t i = 0; i < columns.size(); ++i) {
                    columns[i] = AddColumn({Name(cte.Columns[i]), nullptr, {}, {}, nullptr, columns[i]});
                }
            }
            ctes[name] = {cte.Query.get(), std::move(columns)};
        }
        const auto* select = std::get_if<TSelect>(&query.Body);
        if (!select) {
            // Default YQL set operations align fields by name. Schema unions
            // with absent fields require NULL padding and remain on fallback;
            // they must never silently acquire positional SQL semantics.
            const auto& set = std::get<TSetOperation>(query.Body);
            const auto left = Query(*set.Left, parent, ctes);
            const auto right = Query(*set.Right, parent, ctes);
            THashMap<TString, TColumnId> rightByName;
            for (const auto id : right) { rightByName.emplace(Result.Columns[id].Name, id); }
            TVector<TColumnId> alignedRight;
            if (left.size() != right.size()) { Unsupported(query.Range, "set operations with different field sets"); }
            for (const auto id : left) {
                const auto* match = rightByName.FindPtr(Result.Columns[id].Name);
                if (!match) { Unsupported(query.Range, "set operations with different field sets"); }
                alignedRight.push_back(*match);
            }
            Result.SetInputs[&query] = {left, std::move(alignedRight)};
            TVector<TColumnId> outputs;
            for (const auto id : left) { outputs.push_back(AddColumn({Result.Columns[id].Name, nullptr, {}, {}, nullptr, {}})); }
            Result.QueryOutputs[&query] = outputs;
            TScope orderScope;
            for (const auto id : outputs) { orderScope.Columns.push_back({id, {}}); }
            for (const auto& sort : query.OrderBy) { Expression(*sort.Expression, orderScope, ctes, {}); }
            if (query.Limit) { Expression(*query.Limit, {}, ctes, {}); }
            if (query.Offset) { Expression(*query.Offset, {}, ctes, {}); }
            return outputs;
        }
        TScope scope = select->From ? Source(*select->From, ctes, parent) : TScope{};
        scope.Parent = parent;
        if (select->Where) {
            Expression(*select->Where, scope, ctes, {});
        }
        for (const auto& group : select->GroupBy) {
            Group(group, scope, ctes);
        }
        // Collect names before visiting definitions, allowing window references
        // to be resolved independently of definition order.
        TWindows windows;
        for (const auto& window : select->Windows) {
            if (!windows.emplace(Name(window.Name), &window).second) {
                Error(window.Range, TStringBuilder() << "Duplicate window '" << Name(window.Name) << "'");
            }
        }
        for (const auto& window : select->Windows) {
            Window(window.Specification, scope, ctes, windows);
        }
        TVector<TColumnId> outputs;
        THashSet<TString> usedLabels;
        for (const auto& projection : select->Columns) {
            if (projection.Alias) { usedLabels.insert(Name(*projection.Alias)); }
        }
        size_t projectionIndex = 0;
        for (const auto& projection : select->Columns) {
            const auto ordinal = projectionIndex++;
            const auto& expression = *projection.Expression;
            if (const auto* star = std::get_if<TStar>(&expression.Value)) {
                const auto qualifier = star->Qualifier ? Name(*star->Qualifier) : TString();
                if (star->Qualifier && !scope.Relations.contains(qualifier)) {
                    Error(expression.Range, TStringBuilder() << "Unknown table alias '" << qualifier << "'");
                }
                if (!select->From) {
                    Error(expression.Range, "SELECT * requires a source");
                }
                auto& expansion = Result.Stars[&expression];
                expansion = ExpandColumns(expression, scope, qualifier);
                const auto* coalesces = Result.StarCoalesces.FindPtr(&expression);
                for (const auto id : expansion) {
                    const bool coalesced = coalesces && coalesces->contains(id);
                    outputs.push_back(AddColumn({Result.Columns[id].Name, nullptr, {}, {}, &expression,
                        coalesced ? std::nullopt : std::optional(id)}));
                }
            } else {
                Expression(expression, scope, ctes, windows);
                const auto* input = Result.ColumnReferences.FindPtr(&expression);
                TString name;
                if (projection.Alias) {
                    name = Name(*projection.Alias);
                } else if (input) {
                    name = Result.Columns[*input].Name;
                    // SQL v1 retains explicit relation qualification in the
                    // result of a join, even when the field name is unique.
                    if (scope.Relations.size() > 1) {
                        if (const auto* member = std::get_if<TMember>(&expression.Value)) {
                            if (const auto qualifier = ExpressionName(*member->Object)) {
                                name = *qualifier + "." + name;
                            }
                        }
                    }
                } else {
                    auto index = ordinal;
                    do { name = TStringBuilder() << "column" << index++; } while (usedLabels.contains(name));
                }
                usedLabels.insert(name);
                outputs.push_back(AddColumn({name, nullptr, {}, {}, &expression,
                    input ? std::optional(*input) : std::nullopt}));
            }
        }
        THashSet<TString> outputNames;
        for (const auto id : outputs) {
            if (!outputNames.insert(Result.Columns[id].Name).second) {
                Error(query.Range, TStringBuilder() << "Duplicate output column '" << Result.Columns[id].Name << "'");
            }
        }
        // Projection aliases form the nearest ORDER BY scope. Its parent keeps
        // unprojected input columns available for hidden sort dependencies; WHERE
        // was resolved earlier and therefore cannot see these aliases.
        TScope orderScope;
        orderScope.Parent = &scope;
        for (auto id : outputs) {
            orderScope.Columns.push_back({id, {}});
        }
        if (select->Having) { Expression(*select->Having, orderScope, ctes, windows); }
        for (const auto& sort : select->OrderBy) {
            Expression(*sort.Expression, orderScope, ctes, windows);
        }
        const TScope empty;
        // LIMIT/OFFSET use the empty scope: parameters and constants remain legal,
        // but a column name must not bind to the rows of this SELECT.
        if (query.Limit) { Expression(*query.Limit, empty, ctes, {}); }
        if (query.Offset) { Expression(*query.Offset, empty, ctes, {}); }
        Result.QueryOutputs[&query] = outputs;
        return outputs;
    }

    const TScriptAST& Script;
    TNameResolutionSettings Settings;
    NYql::TWarningPolicy WarningPolicy;
    const TTableLookup& Lookup;
    TResolvedNames Result;
    THashMap<TString, const TParameter*> NamedValues;
    THashMap<TString, const TTypeSyntax*> DeclaredTypes;
    size_t LambdaDepth = 0;
    THashSet<std::pair<TString, TString>> SeenTables;
    TVector<std::pair<TString, TString>> TableReferences;
};

} // namespace

TTableReferencesResult CollectTableReferences(const TScriptAST& script, TNameResolutionSettings settings) {
    TTableReferencesResult result;
    const TTableLookup lookup;
    try {
        result.Tables = TResolver(script, std::move(settings), lookup).CollectTables(result.ProviderPragmas);
    } catch (const TResolutionError& error) {
        result.Issues.AddIssue(error.Issue);
    }
    return result;
}

TNameResolutionResult ResolveNames(const TScriptAST& script, TNameResolutionSettings settings, const TTableLookup& lookup) {
    TNameResolutionResult result;
    try {
        result.Names = TResolver(script, std::move(settings), lookup).Run();
    } catch (const TResolutionError& error) {
        result.Issues.AddIssue(error.Issue);
    }
    return result;
}

} // namespace NKikimr::NKqp::NNewYql
