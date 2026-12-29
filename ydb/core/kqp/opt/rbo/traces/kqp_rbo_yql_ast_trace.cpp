#include "kqp_rbo_yql_ast_trace.h"

#include <ydb/library/yql/dq/type_ann/dq_type_ann.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>

#include <util/generic/hash_set.h>
#include <util/generic/strbuf.h>
#include <util/generic/yexception.h>
#include <util/stream/output.h>

#include <cstddef>
#include <utility>

namespace NKikimr::NKqp::NYqlAstTrace {

// Only the emitter knows which logical, YQL and physical operators represent
// the same family. Other callables retain the theme's normal operator color.
optimizer_trace::OperatorColor OperatorColorFor(std::string_view op) {
    using EColor = optimizer_trace::OperatorColor;
    if (op.starts_with("KqpOp")) {
        op.remove_prefix(5);
    }
    if (op == "AddDependencies" || op == "Correlated" || op == "CBOTree" || op == "KqpInfuseDependents" ||
        op == "Join" || op == "DependentJoin" || op == "IndexLookupJoin" || op == "TableLookupJoin" ||
        op == "BlockHashJoinCore" || op == "GraceJoinCore" ||
        op == "MapJoinCore" || op == "CommonJoinCore" || op == "EquiJoin") {
        return EColor::Violet;
    }
    if (op.starts_with("DqCn") || op == "DqStage" || op == "DqPhyStage") return EColor::Blue;
    if (op == "Filter" || op == "JoinFilter" || op == "YqlWhere" || op == "YqlHaving" ||
        op == "WideFilter" || op == "KqpOlapFilter" || op == "BlockCompress") {
        return EColor::Blue;
    }
    if (op == "Read" || op == "EmptySource" || op == "TableLookup" || op == "TableFullScan" || op == "TableRangeScan" || op == "KqlReadTableRanges" ||
        op == "KqpReadTable" || op == "KqpReadTableRanges" || op == "KqpBlockReadOlapTableRanges" ||
        op == "KqpWideReadOlapTableRanges" || op == "KqpReadOlapTableRanges") {
        return EColor::Teal;
    }
    if (op == "Aggregate" || op == "GroupingSets" || op == "Window" || op == "YqlAgg" || op == "YqlWindow" ||
        op == "YqlGroup" || op == "YqlAggWin" || op == "YqlWin" || op == "YqlGrouping" ||
        op == "DqPhyHashCombine" || op == "DqPhyHashMerge") {
        return EColor::Amber;
    }
    if (op == "Sort" || op == "TopSort" || op == "YqlSort" || op == "WideSort" || op == "WideSortBlocks" ||
        op == "WideTopSort" || op == "WideTop" || op == "Limit" || op == "Take" || op == "WideTakeBlocks") {
        return EColor::Rose;
    }
    return EColor::Default;
}

namespace {

std::string ToStdString(TStringBuf value) {
    return std::string(value.data(), value.size());
}

const char* NodeTypeName(NYql::TExprNode::EType type) {
    switch (type) {
        case NYql::TExprNode::List:
            return "List";
        case NYql::TExprNode::Atom:
            return "Atom";
        case NYql::TExprNode::Callable:
            return "Callable";
        case NYql::TExprNode::Lambda:
            return "Lambda";
        case NYql::TExprNode::Argument:
            return "Argument";
        case NYql::TExprNode::Arguments:
            return "Arguments";
        case NYql::TExprNode::World:
            return "World";
    }
    return "Unknown";
}

bool HasContent(const NYql::TExprNode& node) {
    return node.IsCallable() || node.IsAtom() || node.IsArgument();
}

std::string RawContent(const NYql::TExprNode& node) {
    if (!HasContent(node)) {
        return {};
    }
    if (node.Flags() & NYql::TNodeFlags::BinaryContent) {
        return "<binary>";
    }
    return ToStdString(node.Content());
}

bool NeedsQuoting(std::string_view value) {
    if (value.empty()) {
        return true;
    }

    for (const char ch : value) {
        if (ch == '"' || ch == '\\' || ch == '(' || ch == ')' || ch == '[' || ch == ']' ||
            ch == '{' || ch == '}' || ch == '\n' || ch == '\r' || ch == '\t' || ch == ' ') {
            return true;
        }
    }

    return false;
}

std::string Quote(std::string_view value) {
    std::string out;
    out.reserve(value.size() + 2);
    out.push_back('"');
    for (const char ch : value) {
        switch (ch) {
            case '\\':
                out += "\\\\";
                break;
            case '"':
                out += "\\\"";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                out.push_back(ch);
                break;
        }
    }
    out.push_back('"');
    return out;
}

std::string TokenFromContent(const std::string& value) {
    std::string token = value;
    if (NeedsQuoting(token)) {
        token = Quote(token);
    }
    return token;
}

std::string ExprHead(const NYql::TExprNode& node) {
    if (node.IsCallable()) {
        return TokenFromContent(RawContent(node));
    }
    if (node.IsAtom()) {
        return TokenFromContent(RawContent(node));
    }
    if (node.IsArgument()) {
        return "$" + TokenFromContent(RawContent(node));
    }
    if (node.IsList()) {
        return "List";
    }
    if (node.IsLambda()) {
        return "Lambda";
    }
    if (node.IsArguments()) {
        return "Arguments";
    }
    if (node.IsWorld()) {
        return "World";
    }
    return NodeTypeName(node.Type());
}

std::string OperatorName(const NYql::TExprNode& node) {
    if (node.IsCallable()) {
        return TokenFromContent(RawContent(node));
    }
    return NodeTypeName(node.Type());
}

void AppendToken(std::string& line, const std::string& token) {
    if (!line.empty()) {
        line.push_back(' ');
    }
    line += token;
}

// Only the settings slot of DqStage and DqPhyStage has these semantics.
// Literal pairs elsewhere (including user data) keep their original values.
const char* StageIdentityField(const NYql::TExprNode& tuple) {
    using TSettings = NYql::NDq::TDqStageSettings;
    if (!tuple.IsList() || tuple.ChildrenSize() != 2 || !tuple.Child(0)->IsAtom() || !tuple.Child(1)->IsAtom()) return nullptr;
    const auto key = tuple.Child(0)->Content();
    if (key == TSettings::IdSettingName) return "StageGuid";
    if (key == TSettings::LogicalIdSettingName) return "LogicalStageId";
    return nullptr;
}

// Block propagation rewrites the receiving program's argument. The hash
// and the producer's logical schema alone cannot tell us what it accepts.
void AddChannelFormat(optimizer_trace::Node& node, const NYql::TExprNode& stage,
                      const NYql::TExprNode& inputs, size_t index) {
    if (!stage.IsCallable("DqPhyStage") || stage.ChildrenSize() < 2 || stage.Child(0) != &inputs) return;
    const auto* program = stage.Child(1);
    if (!program->IsLambda() || !program->ChildrenSize()) return;
    const auto* args = program->Child(0);
    if (!args->IsArguments() || args->ChildrenSize() != inputs.ChildrenSize()) return;
    const auto type = args->Child(index)->GetTypeAnn();
    if (!type || (type->GetKind() != NYql::ETypeAnnotationKind::Stream && type->GetKind() != NYql::ETypeAnnotationKind::Flow)) return;
    const char* format = NYql::IsWideSequenceBlockType(*type) ? "Blocks" :
        NYql::IsWideFlowOrStreamType(*type) ? "Wide rows" : "Rows";
    node.fields.emplace_back("ChannelFormat", format);
}

// Interned declarations, literals and argument references can otherwise
// connect hundreds of unrelated branches. Keep their exact spelling at the
// use. Never fold a nonliteral child or follow unbounded / cyclic input.
bool AppendLiteral(std::string& out, const NYql::TExprNode& expr, size_t depth, bool settings = false) {
    constexpr size_t MaxLiteral = 256;
    if (depth > 6 || expr.ChildrenSize() > 12 || out.size() >= MaxLiteral) return false;
    if (expr.IsAtom() || expr.IsArgument()) {
        if (expr.Content().size() > MaxLiteral - out.size()) return false;
        out += ExprHead(expr);
        return out.size() <= MaxLiteral;
    }
    const bool type = expr.IsCallable({"DataType", "PgType", "DecimalType", "ResourceType",
        "VoidType", "NullType", "UnitType", "EmptyListType", "EmptyDictType", "OptionalType",
        "TupleType", "ListType", "BlockType", "ScalarType", "FlowType", "StreamType"}) ||
        (depth && expr.IsCallable("StructType"));
    const bool value = expr.IsCallable({"Void", "Null", "Int8", "Int16", "Int32", "Int64",
        "Uint8", "Uint16", "Uint32", "Uint64", "Double", "Float", "Bool", "String", "Utf8",
        "Decimal", "Date", "Date32", "Datetime", "Datetime64", "Timestamp", "Timestamp64",
        "Interval", "Interval64", "Uuid", "YqlAggFactory", "KqpTable", "Nothing"});
    const bool wrapper = expr.IsCallable({"Just", "SafeCast", "Cast", "AsScalar"});
    // A cast of a column or a lookup on a computed tuple is an operation.
    // Only a direct slot on the lambda argument is a simple reference.
    const bool slot = !depth && expr.IsCallable({"Member", "Nth"}) && expr.ChildrenSize() == 2 &&
                      expr.Child(0)->IsArgument() && expr.Child(1)->IsAtom();
    if (!type && !value && !wrapper && !slot && !expr.IsList() && !expr.IsArguments()) return false;
    out.push_back('(');
    out += ExprHead(expr);
    for (const auto& child : expr.Children()) {
        if (!child || (wrapper && child->IsArgument())) return false;
        if (settings && StageIdentityField(*child)) continue;
        out.push_back(' ');
        if (!AppendLiteral(out, *child, depth + 1)) return false;
    }
    out.push_back(')');
    return out.size() <= MaxLiteral;
}

std::string InlineToken(const NYql::TExprNode& expr, bool settings) {
    if (expr.IsAtom() || expr.IsArgument() || expr.IsWorld()) {
        return ExprHead(expr);
    }
    std::string literal;
    if (AppendLiteral(literal, expr, 0, settings)) return literal;
    return {};
}

// Leave room for the structured representation. Avoid constructing a huge
// pretty-printed string only to discover that the whole tile would be lost.
class TAstText : public IOutputStream {
public:
    std::string Value;

private:
    void DoWrite(const void* data, size_t size) override {
        constexpr size_t Limit = 4 * 1024 * 1024;
        Y_ENSURE(size <= Limit - Value.size(), "AST text exceeds display budget");
        Value.append(static_cast<const char*>(data), size);
    }
};

// Traverse in input order. Expanding one occurrence before its siblings keeps
// shared expressions as references, even across stages, without recursive calls.
class TTreeBuilder {
public:
    optimizer_trace::Node Build(const NYql::TExprNode& expr, size_t parentDepth = 0) {
        optimizer_trace::Node root;
        struct TFrame {
            const NYql::TExprNode* Expr;
            optimizer_trace::Node* Node;
            bool Settings = false;
            size_t Next = 0;
        };
        TVector<TFrame> stack{{&expr, &root}};
        while (!stack.empty()) {
            auto& frame = stack.back();
            const auto& current = *frame.Expr;
            auto& node = *frame.Node;
            if (frame.Next == 0) {
                // A shared list can appear both in stage settings and as a
                // normal expression. They have different projections.
                auto& visited = frame.Settings ? VisitedSettings : Visited;
                const auto id = (frame.Settings ? "settings-" : "expr-") + std::to_string(current.UniqueId());
                if (!visited.insert(current.UniqueId()).second) {
                    node = optimizer_trace::Node::ref(id);
                    stack.pop_back();
                    continue;
                }
                node.id = id;
                node.op = OperatorName(current);
                node.label = current.IsCallable() ? node.op : ExprHead(current);
                node.color = OperatorColorFor(node.op);
                if (stack.size() >= 3 && node.op.starts_with("DqCn")) {
                    const auto& inputs = stack[stack.size() - 2];
                    // Next advanced before this child was pushed. Use the
                    // original input slot, including any inlined siblings.
                    AddChannelFormat(node, *stack[stack.size() - 3].Expr, *inputs.Expr, inputs.Next - 1);
                }
            }
            if (frame.Next == current.ChildrenSize()) {
                stack.pop_back();
                continue;
            }
            const auto i = frame.Next++;
            const auto* child = current.Child(i);
            if (!child) {
                continue;
            }
            if (frame.Settings && StageIdentityField(*child)) continue;
            // Keep the output and keys together. The final two atoms are
            // execution decisions, also available verbatim in Text.
            if (current.IsCallable("DqCnHashShuffle") && child->IsAtom() && (i == 2 || i == 3)) {
                node.fields.emplace_back(i == 2 ? "UseSpilling" : "HashFunction", RawContent(*child));
                continue;
            }
            const bool settings = i == 2 && child->IsList() && current.IsCallable({"DqStage", "DqPhyStage"});
            if (settings) {
                // IDs are generated afresh on each compilation. Keep them
                // inspectable without comparing them as part of the program.
                for (const auto& tuple : child->Children()) {
                    if (const auto* key = StageIdentityField(*tuple)) {
                        node.fields.emplace_back(key, RawContent(*tuple->Child(1)));
                    }
                }
            }
            if (auto token = InlineToken(*child, settings); !token.empty() && node.label.size() < 64 * 1024) {
                AppendToken(node.label, token);
                continue;
            }
            if (parentDepth + stack.size() == optimizer_trace::Node::MaxDepth) {
                Truncated = true;
                AppendToken(node.label, "[AST exceeds viewer depth limit]");
                stack.pop_back();
                continue;
            }
            const auto input = "$" + std::to_string(i);
            AppendToken(node.label, input);
            node.inputLabels.push_back(input);
            // No other child is appended to this vector while this frame is live.
            stack.push_back({child, &node.children.emplace_back(), settings});
        }
        return root;
    }

    void AddSource(optimizer_trace::Tile& tile, NYql::TExprContext& ctx, const NYql::TExprNode& expr) const {
        if (Truncated) {
            return; // Do not hand an over-deep graph to the recursive printer.
        }
        try {
            NYql::TConvertToAstSettings settings;
            settings.RefAtoms = true;
            settings.AllowFreeArgs = true;
            const auto ast = NYql::ConvertToAst(expr, ctx, settings);
            if (ast.Root) {
                TAstText text;
                ast.Root->PrettyPrintTo(text, NYql::TAstPrintFlags::PerLine | NYql::TAstPrintFlags::ShortQuote);
                tile.withText(std::move(text.Value));
            }
        } catch (const std::exception&) {
            // Some intermediate fragments do not form a printable YQL program.
            // Keep the structured tile and let compilation continue.
        }
    }

    optimizer_trace::Node BuildList(const TVector<NYql::TExprNode::TPtr>& nodes,
                                   const std::string& name, const std::string& inputName) {
        optimizer_trace::Node root{.op = name, .label = name};
        for (size_t i = 0; i < nodes.size(); ++i) {
            if (nodes[i]) {
                root.inputLabels.push_back(inputName + " " + std::to_string(i));
                root.children.push_back(Build(*nodes[i], 1));
            }
        }
        return root;
    }

private:
    bool Truncated = false;
    THashSet<ui64> Visited;
    THashSet<ui64> VisitedSettings;
};

} // namespace

optimizer_trace::Node BuildExprTree(const NYql::TExprNode& expr) {
    return TTreeBuilder().Build(expr);
}

optimizer_trace::Node BuildExprListTree(const TVector<NYql::TExprNode::TPtr>& nodes,
                                       const std::string& name, const std::string& inputName) {
    return TTreeBuilder().BuildList(nodes, name, inputName);
}

optimizer_trace::Tile ExprTile(NYql::TExprContext& ctx, const std::string& title, const NYql::TExprNode& expr) {
    TTreeBuilder builder;
    auto tile = optimizer_trace::Tile::tree(title, builder.Build(expr));
    builder.AddSource(tile, ctx, expr);
    return tile;
}

optimizer_trace::Tile PhysicalListTile(NYql::TExprContext& ctx, const std::string& title,
                                       const TVector<NYql::TExprNode::TPtr>& nodes,
                                       const std::string& group, const std::string& role) {
    TTreeBuilder builder;
    auto tile = optimizer_trace::Tile::tree(title, builder.BuildList(nodes, group, role));
    // Print the list in one pass so shared stages have a single let-binding.
    // Allocate the synthetic root outside the compiler's ID space.
    NYql::TExprContext display(ctx.NextUniqueId);
    NYql::TExprNode::TListType present;
    for (const auto& node : nodes) {
        if (node) {
            present.push_back(node);
        }
    }
    const auto list = display.NewList(NYql::TPositionHandle{}, std::move(present));
    builder.AddSource(tile, ctx, *list);
    tile.series = PhysicalSeries;
    return tile;
}

} // namespace NKikimr::NKqp::NYqlAstTrace
