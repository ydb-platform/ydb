#include "translator.h"

#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/core/sql_types/normalize_name.h>
#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/antlr4_ansi/lexer.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4/proto_parser.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4_ansi/proto_parser.h>
#include <yql/essentials/sql/v1/translation/antlr_token.h>
#include <yql/essentials/sql/v1/translation/sql.h>
#include <yql/essentials/sql/v1/translation/sql_query.h>

#include <util/stream/str.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>

#include <optional>
#include <vector>

namespace NKikimr::NKqp {
    namespace {

        using namespace NSQLv1Generated;

        constexpr TStringBuf Alias = "ApplyRemoteEmbedder";

        bool IsFunctionName(TStringBuf name, TStringBuf expectedName, bool normalize) {
            TString decoded;
            if (name.size() >= 2 && name.StartsWith('`') && name.EndsWith('`')) {
                name.Skip(1);
                TStringOutput out(decoded);
                size_t consumed = 0;
                if (NYql::UnescapeArbitraryAtom(name, '`', &out, &consumed) != NYql::EUnescapeResult::OK || consumed != name.size()) {
                    return false;
                }
                name = decoded;
            } else if (name.size() >= 2 && name.StartsWith('"') && name.EndsWith('"')) {
                // A doubled quote cannot be part of these builtin names.
                name = name.SubStr(1, name.size() - 2);
            }
            TString normalized;
            if (normalize && name.Contains('_')) {
                normalized = name;
                if (NYql::NormalizeName({}, normalized)) {
                    return false;
                }
                name = normalized;
            }
            return AsciiEqualsIgnoreCase(name, expectedName);
        }

        bool MayContainFunction(TStringBuf query, TStringBuf lowerName) {
            size_t matched = 0;
            for (const char c : query) {
                if (c == '_') {
                    continue;
                }
                const auto lower = AsciiToLower(c);
                if (lower == lowerName[matched]) {
                    if (++matched == lowerName.size()) {
                        return true;
                    }
                } else {
                    matched = lower == lowerName.front() ? 1 : 0;
                }
            }
            return query.Contains('`') && query.Contains('\\');
        }

        void SetToken(TToken& token, const TToken& source, ui32 id, ui32 element, TStringBuf value) {
            token = source;
            token.SetId(id);
            token.SetElement(element);
            token.SetValue(TString(value));
        }

        // The synthetic qualified name represents one token in the SQL text.
        void SetQualifiedNameTokenRange(google::protobuf::Message& node, ui32 index) {
            using google::protobuf::FieldDescriptor;
            const auto* descriptor = node.GetDescriptor();
            const auto* start = descriptor->FindFieldByName("StartTokenIndex");
            const auto* end = descriptor->FindFieldByName("EndTokenIndex");
            if (!start || !end) {
                return;
            }

            const auto* reflection = node.GetReflection();
            reflection->SetUInt32(&node, start, index);
            reflection->SetUInt32(&node, end, index);
            std::vector<const FieldDescriptor*> fields;
            reflection->ListFields(node, &fields);
            for (const auto* field : fields) {
                if (field->cpp_type() == FieldDescriptor::CPPTYPE_MESSAGE) {
                    SetQualifiedNameTokenRange(*reflection->MutableMessage(&node, field), index);
                }
            }
        }

        TToken& IdentifierToken(TRule_id_or_type& id) {
            return *id.MutableAlt_id_or_type1()->MutableRule_id1()->MutableAlt_id1()->MutableRule_identifier1()->MutableToken1();
        }

        TToken& IdentifierToken(TRule_an_id_or_type& id) {
            return IdentifierToken(*id.MutableAlt_an_id_or_type1()->MutableRule_id_or_type1());
        }

        template <class TQualifiedName>
        void SetQualifiedNamePrefix(TQualifiedName& name, const TToken& source, TStringBuf module) {
            using TLexer = NALPDefaultAntlr4::SQLv1Antlr4Lexer;
            SetToken(IdentifierToken(*name.MutableRule_an_id_or_type1()), source, TLexer::TOKEN_ID_PLAIN, 1, module);
            SetToken(*name.MutableToken2(), source, TLexer::TOKEN_NAMESPACE, 2, "::");
        }

        template <class TQualifiedName>
        void SetRemoteEmbedderName(TQualifiedName& name, TToken& function, const TToken& source) {
            using TLexer = NALPDefaultAntlr4::SQLv1Antlr4Lexer;
            SetQualifiedNamePrefix(name, source, "Knn");
            SetToken(function, source, TLexer::TOKEN_ID_PLAIN, 1, Alias);
        }

        const TToken& NameToken(const TRule_unary_casual_subexpr& expr, bool ansi) {
            const auto& block = expr.GetBlock1();
            if (ansi && block.HasAlt2()) {
                return block.GetAlt2().GetRule_atom_expr1().GetAlt_atom_expr1().GetRule_literal_value1().GetAlt_literal_value3().GetToken1();
            }
            return block.GetAlt1().GetRule_id_expr1().GetAlt_id_expr1().GetRule_identifier1().GetToken1();
        }

        const TToken& NameToken(const TRule_in_unary_casual_subexpr& expr, bool ansi) {
            const auto& block = expr.GetBlock1();
            if (ansi && block.HasAlt2()) {
                return block.GetAlt2().GetRule_in_atom_expr1().GetAlt_in_atom_expr1().GetRule_literal_value1().GetAlt_literal_value3().GetToken1();
            }
            return block.GetAlt1().GetRule_id_expr_in1().GetAlt_id_expr_in1().GetRule_identifier1().GetToken1();
        }

        auto& QualifiedName(TRule_unary_casual_subexpr& expr) {
            return *expr.MutableBlock1()->MutableAlt2()->MutableRule_atom_expr1()->MutableAlt_atom_expr7();
        }

        auto& QualifiedName(TRule_in_unary_casual_subexpr& expr) {
            return *expr.MutableBlock1()->MutableAlt2()->MutableRule_in_atom_expr1()->MutableAlt_in_atom_expr6();
        }

        template <class TExpression>
        void QualifyCall(TExpression& expr, bool ansi) {
            const auto& suffix = expr.GetRule_unary_subexpr_suffix2().GetBlock1();
            if (suffix.empty() || !suffix[0].GetBlock1().HasAlt2()) {
                return;
            }
            const auto& token = NameToken(expr, ansi);
            if (!expr.GetBlock1().HasAlt1() && !TStringBuf(token.GetValue()).StartsWith('"')) {
                return;
            }
            if (IsFunctionName(token.GetValue(), Alias, /*normalize=*/true)) {
                const auto index = expr.GetBlock1().GetStartTokenIndex();
                const TToken source = token; // Switching alternatives invalidates the original token.
                auto& name = QualifiedName(expr);
                auto& function = IdentifierToken(*name.MutableBlock3()->MutableAlt1()->MutableRule_id_or_type1());
                SetRemoteEmbedderName(name, function, source);
                SetQualifiedNameTokenRange(*expr.MutableBlock1(), index);
            }
        }

        void QualifyCall(TRule_using_call_expr& expr, bool ansi) {
            const auto& block = expr.GetBlock1();
            if (!block.HasAlt2()) {
                return;
            }
            const auto& identifier = block.GetAlt2().GetRule_an_id_expr1();
            const auto& token = ansi && identifier.HasAlt_an_id_expr2()
                                    ? identifier.GetAlt_an_id_expr2().GetToken1()
                                    : identifier.GetAlt_an_id_expr1().GetRule_id_expr1().GetAlt_id_expr1().GetRule_identifier1().GetToken1();
            if (identifier.HasAlt_an_id_expr2() && !TStringBuf(token.GetValue()).StartsWith('"')) {
                return;
            }
            if (IsFunctionName(token.GetValue(), Alias, /*normalize=*/false)) {
                const auto index = block.GetStartTokenIndex();
                const TToken source = token;
                auto& name = *expr.MutableBlock1()->MutableAlt1();
                auto& function = IdentifierToken(*name.MutableRule_an_id_or_type3());
                SetRemoteEmbedderName(name, function, source);
                SetQualifiedNameTokenRange(*expr.MutableBlock1(), index);
            }
        }

        template <class TExpression>
        void ReplaceTableRowCall(TExpression& expression, bool ansi, TStringBuf yql) {
            const auto& suffix = expression.GetRule_unary_subexpr_suffix2().GetBlock1();
            if (suffix.empty() || !suffix[0].GetBlock1().HasAlt2()) {
                return;
            }
            const auto& call = suffix[0].GetBlock1().GetAlt2().GetRule_invoke_expr1();
            const auto& tail = call.GetRule_invoke_expr_tail4();
            if (call.HasBlock2() || tail.HasBlock1() || tail.HasBlock2()) {
                return;
            }

            const auto& token = NameToken(expression, ansi);
            if ((!expression.GetBlock1().HasAlt1() && !TStringBuf(token.GetValue()).StartsWith('"'))
                || !IsFunctionName(token.GetValue(), "TableRow", /*normalize=*/true))
            {
                return;
            }

            // The surrounding DEFAULT retains its SQL text and source positions.
            const auto index = expression.GetBlock1().GetStartTokenIndex();
            const TToken source = token;
            auto& name = QualifiedName(expression);
            SetQualifiedNamePrefix(name, source, "YQL");
            SetToken(*name.MutableBlock3()->MutableAlt2()->MutableToken1(), source,
                NALPDefaultAntlr4::SQLv1Antlr4Lexer::TOKEN_STRING_VALUE, 1, yql);
            SetQualifiedNameTokenRange(*expression.MutableBlock1(), index);
            expression.MutableRule_unary_subexpr_suffix2()->MutableBlock1()->DeleteSubrange(0, 1);
        }

        void ReplaceDefaultTableRowCalls(google::protobuf::Message& message, bool ansi, TStringBuf yql, bool inDefault) {
            struct TVisit {
                google::protobuf::Message* Node;
                bool InDefault;
            };
            TVector<TVisit> pending{{&message, inDefault}};
            std::vector<const google::protobuf::FieldDescriptor*> fields;
            while (!pending.empty()) {
                auto [node, insideDefault] = pending.back();
                pending.pop_back();
                const auto* type = node->GetDescriptor();
                if (type == TRule_column_option::descriptor()) {
                    auto& option = static_cast<TRule_column_option&>(*node);
                    if (option.HasAlt_column_option3()) {
                        pending.push_back({option.MutableAlt_column_option3()->MutableRule_default_value1()->MutableRule_expr2(), true});
                    }
                    continue;
                }
                if (insideDefault && type == TRule_unary_casual_subexpr::descriptor()) {
                    ReplaceTableRowCall(static_cast<TRule_unary_casual_subexpr&>(*node), ansi, yql);
                } else if (insideDefault && type == TRule_in_unary_casual_subexpr::descriptor()) {
                    ReplaceTableRowCall(static_cast<TRule_in_unary_casual_subexpr&>(*node), ansi, yql);
                }

                const auto* reflection = node->GetReflection();
                reflection->ListFields(*node, &fields);
                for (const auto* field : fields) {
                    if (field->cpp_type() != google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
                        continue;
                    }
                    if (field->is_repeated()) {
                        for (int i = 0; i < reflection->FieldSize(*node, field); ++i) {
                            pending.push_back({reflection->MutableRepeatedMessage(node, field, i), insideDefault});
                        }
                    } else {
                        pending.push_back({reflection->MutableMessage(node, field), insideDefault});
                    }
                }
            }
        }

        void QualifyFunctionCall(google::protobuf::Message& node, bool ansi) {
            const auto* type = node.GetDescriptor();
            if (type == TRule_unary_casual_subexpr::descriptor()) {
                QualifyCall(static_cast<TRule_unary_casual_subexpr&>(node), ansi);
            } else if (type == TRule_in_unary_casual_subexpr::descriptor()) {
                QualifyCall(static_cast<TRule_in_unary_casual_subexpr&>(node), ansi);
            } else if (type == TRule_using_call_expr::descriptor()) {
                QualifyCall(static_cast<TRule_using_call_expr&>(node), ansi);
            }
        }

        void QualifyCalls(google::protobuf::Message& message, bool ansi) {
            struct TVisit {
                google::protobuf::Message* Node;
                std::optional<ui32> SharedStatementStart;
            };
            TVector<TVisit> pending{{&message, std::nullopt}};
            TVector<TVisit> sharedCalls;
            ui32 lastViewStart = 0;
            std::vector<const google::protobuf::FieldDescriptor*> fields;
            while (!pending.empty()) {
                auto [node, sharedStatementStart] = pending.back();
                pending.pop_back();
                const auto* type = node->GetDescriptor();
                // Stored SQL uses the standard function names at both creation and recompilation.
                if (type == TRule_create_view_stmt::descriptor()) {
                    const auto& view = static_cast<const TRule_create_view_stmt&>(*node);
                    if (view.GetBlock7().HasAlt1()) {
                        lastViewStart = Max(lastViewStart, view.GetStartTokenIndex());
                    }
                    continue;
                }
                if (type == TRule_generated_always::descriptor()) {
                    continue;
                }
                if (!sharedStatementStart && type == TRule_sql_stmt_core::descriptor()) {
                    const auto& stmt = static_cast<const TRule_sql_stmt_core&>(*node);
                    if (NSQLTranslationV1::NeedUseForAllStatements(stmt.Alt_case())) {
                        sharedStatementStart = stmt.GetStartTokenIndex();
                    }
                }
                if (!sharedStatementStart) {
                    QualifyFunctionCall(*node, ansi);
                } else if (type == TRule_unary_casual_subexpr::descriptor() || type == TRule_in_unary_casual_subexpr::descriptor() || type == TRule_using_call_expr::descriptor()) {
                    sharedCalls.push_back({node, sharedStatementStart});
                }

                const auto* reflection = node->GetReflection();
                reflection->ListFields(*node, &fields);
                for (const auto* field : fields) {
                    if (field->cpp_type() != google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
                        continue;
                    }
                    if (field->is_repeated()) {
                        for (int i = 0; i < reflection->FieldSize(*node, field); ++i) {
                            pending.push_back({reflection->MutableRepeatedMessage(node, field, i), sharedStatementStart});
                        }
                    } else {
                        pending.push_back({reflection->MutableMessage(node, field), sharedStatementStart});
                    }
                }
            }
            // CREATE VIEW AS SELECT stores preceding named expressions and other shared statements.
            for (const auto& [node, start] : sharedCalls) {
                if (!lastViewStart || *start >= lastViewStart) {
                    QualifyFunctionCall(*node, ansi);
                }
            }
        }

        enum class ESqlParserMode {
            Standard,
            Query,
            DefaultExpression,
        };

        class TKqpSqlParser final: public NSQLTranslation::IParser {
        public:
            TKqpSqlParser(std::unique_ptr<NSQLTranslation::IParser> parser, bool ansi, ESqlParserMode mode)
                : Parser_(std::move(parser))
                , Ansi_(ansi)
                , Mode_(mode)
            {
            }

            google::protobuf::Message* Parse(const TString& query, const TString& queryName,
                                             NAST::IErrorCollector& err, google::protobuf::Arena* arena) override {
                auto* ast = Parser_->Parse(query, queryName, err, arena);
                if (!ast) {
                    return nullptr;
                }
                if (Mode_ == ESqlParserMode::DefaultExpression) {
                    if (MayContainFunction(query, "tablerow")) {
                        // The scalar SELECT binds "row" as the argument of its projection lambda.
                        ReplaceDefaultTableRowCalls(*ast, Ansi_, "'row'", /*inDefault=*/true);
                    }
                    return ast;
                }
                if (MayContainFunction(query, "applyremoteembedder")) {
                    // Keep the original SQL and token positions for hints and diagnostics.
                    QualifyCalls(*ast, Ansi_);
                }
                if (MayContainFunction(query, "default") && MayContainFunction(query, "tablerow")) {
                    const TString marker = TStringBuilder() << "'(" << DefaultTableRowCallable << ")'";
                    ReplaceDefaultTableRowCalls(*ast, Ansi_, marker, /*inDefault=*/false);
                }
                return ast;
            }

        private:
            const std::unique_ptr<NSQLTranslation::IParser> Parser_;
            const bool Ansi_;
            const ESqlParserMode Mode_;
        };

        class TKqpSqlParserFactory final: public NSQLTranslation::IParserFactory {
        public:
            TKqpSqlParserFactory(NSQLTranslation::TParserFactoryPtr factory, bool ansi, ESqlParserMode mode)
                : Factory_(std::move(factory))
                , Ansi_(ansi)
                , Mode_(mode)
            {
            }

            std::unique_ptr<NSQLTranslation::IParser> MakeParser() const override {
                return std::make_unique<TKqpSqlParser>(Factory_->MakeParser(), Ansi_, Mode_);
            }

        private:
            const NSQLTranslation::TParserFactoryPtr Factory_;
            const bool Ansi_;
            const ESqlParserMode Mode_;
        };

        NSQLTranslation::TTranslatorPtr MakeTranslator(bool isAmbiguityError, ESqlParserMode mode) {
            NSQLTranslationV1::TLexers lexers;
            lexers.Antlr4 = NSQLTranslationV1::MakeAntlr4LexerFactory();
            lexers.Antlr4Ansi = NSQLTranslationV1::MakeAntlr4AnsiLexerFactory();

            NSQLTranslationV1::TParsers parsers;
            parsers.Antlr4 = NSQLTranslationV1::MakeAntlr4ParserFactory(isAmbiguityError);
            parsers.Antlr4Ansi = NSQLTranslationV1::MakeAntlr4AnsiParserFactory();
            if (mode != ESqlParserMode::Standard) {
                parsers.Antlr4 = MakeIntrusive<TKqpSqlParserFactory>(std::move(parsers.Antlr4), /*ansi=*/false, mode);
                parsers.Antlr4Ansi = MakeIntrusive<TKqpSqlParserFactory>(std::move(parsers.Antlr4Ansi), /*ansi=*/true, mode);
            }
            return NSQLTranslationV1::MakeTranslator(lexers, parsers);
        }

    } // namespace

    NSQLTranslation::TTranslatorPtr MakeKqpSqlV1Translator(bool isAmbiguityError, bool enableRemoteEmbedderAlias) {
        return MakeTranslator(isAmbiguityError, enableRemoteEmbedderAlias ? ESqlParserMode::Query : ESqlParserMode::Standard);
    }

    NSQLTranslation::TTranslatorPtr MakeKqpDefaultExpressionTranslator(bool isAmbiguityError) {
        return MakeTranslator(isAmbiguityError, ESqlParserMode::DefaultExpression);
    }

} // namespace NKikimr::NKqp
