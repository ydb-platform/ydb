#include "translator.h"

#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/sql/v1/proto_parser/token.h>

#include <google/protobuf/arena.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

#include <algorithm>
#include <tuple>

namespace NKikimr::NKqp {
namespace {

using NYql::TAstNode;
using NYql::TPosition;

TAstNode* Unquote(TAstNode& node) {
    if (node.IsListOfSize(2) && node.GetChild(0)->IsAtom() && node.GetChild(0)->GetContent() == "quote") {
        return node.GetChild(1);
    }

    return nullptr;
}

TAstNode* GetGeneratedExpression(TAstNode& node) {
    if (!node.IsListOfSize(2)) {
        return nullptr;
    }

    const auto* name = Unquote(*node.GetChild(0));
    if (!name || !name->IsAtom() || name->GetContent() != "generated") {
        return nullptr;
    }

    auto* value = Unquote(*node.GetChild(1));
    if (!value || !value->IsListOfSize(3)) {
        return nullptr;
    }

    auto* expression = Unquote(*value->GetChild(1));
    return expression && expression->IsAtom() ? expression : nullptr;
}

THashMap<TStringBuf, TVector<TAstNode*>> CollectGeneratedExpressions(TAstNode& root) {
    THashMap<TStringBuf, TVector<TAstNode*>> expressions;
    THashSet<const TAstNode*> visited;
    TVector<TAstNode*> pending{&root};
    while (!pending.empty()) {
        auto* node = pending.back();
        pending.pop_back();
        if (!node->IsList() || !visited.insert(node).second) {
            continue;
        }

        if (auto* expression = GetGeneratedExpression(*node)) {
            expressions[expression->GetContent()].push_back(expression);
        } else {
            const auto children = node->GetChildren();
            pending.insert(pending.end(), children.rbegin(), children.rend());
        }
    }

    return expressions;
}

THashMap<TString, TVector<TPosition>> CollectSourcePositions(const google::protobuf::Message& root,
    const NSQLTranslation::TParsedTokenList& tokens, const TString& file)
{
    using NSQLv1Generated::TRule_generated_always;
    THashMap<TString, TVector<TPosition>> positions;
    TVector<const google::protobuf::Message*> pending{&root};
    std::vector<const google::protobuf::FieldDescriptor*> fields;
    while (!pending.empty()) {
        const auto* node = pending.back();
        pending.pop_back();
        if (node->GetDescriptor() == TRule_generated_always::descriptor()) {
            const auto& expression = static_cast<const TRule_generated_always&>(*node).GetRule_expr4();
            const auto range = NSQLTranslationV1::GetTokenIndexRange(expression);
            const auto& token = tokens.at(range.Start);
            positions[NSQLTranslationV1::QueryText(tokens, range)].emplace_back(token.LinePos + 1, token.Line, file);
            continue;
        }

        const auto* reflection = node->GetReflection();
        reflection->ListFields(*node, &fields);
        for (const auto* field : fields) {
            if (field->cpp_type() != google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
                continue;
            }
            if (field->is_repeated()) {
                for (int i = 0; i < reflection->FieldSize(*node, field); ++i) {
                    pending.push_back(&reflection->GetRepeatedMessage(*node, field, i));
                }
            } else {
                pending.push_back(&reflection->GetMessage(*node, field));
            }
        }
    }

    return positions;
}

bool Earlier(const TPosition& lhs, const TPosition& rhs) {
    return std::tie(lhs.Row, lhs.Column) < std::tie(rhs.Row, rhs.Column);
}

} // namespace

void RestoreKqpGeneratedColumnPositions(TAstNode& root, const TString& query,
    const NSQLTranslation::TTranslationSettings& settings, NSQLTranslation::ITranslator& translator)
{
    auto expressions = CollectGeneratedExpressions(root);
    if (expressions.empty()) {
        return;
    }

    // The translated expression text carries the DDL position. Recover its token range from the SQL.
    google::protobuf::Arena arena;
    auto parseSettings = settings;
    parseSettings.Arena = &arena;
    NYql::TIssues issues;
    const auto* source = translator.TextToMessage(query, settings.File, issues, settings.MaxErrors, parseSettings);
    if (!source) {
        return;
    }

    NSQLTranslation::TParsedTokenList tokens;
    auto lexer = translator.MakeLexer(settings);
    if (!NSQLTranslation::Tokenize(*lexer, query, settings.File, tokens, issues, settings.MaxErrors)) {
        return;
    }

    auto positions = CollectSourcePositions(*source, tokens, settings.File);
    for (auto& [expression, nodes] : expressions) {
        auto* locations = positions.FindPtr(TString(expression));
        if (!locations || locations->size() != nodes.size()) {
            continue;
        }

        std::sort(locations->begin(), locations->end(), Earlier);
        std::stable_sort(nodes.begin(), nodes.end(), [](const auto* lhs, const auto* rhs) {
            return Earlier(lhs->GetPosition(), rhs->GetPosition());
        });
        for (size_t i = 0; i < nodes.size(); ++i) {
            nodes[i]->SetPosition((*locations)[i]);
        }
    }
}

} // namespace NKikimr::NKqp
