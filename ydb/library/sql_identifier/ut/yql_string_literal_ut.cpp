#include <ydb/library/sql_identifier/yql_string_literal.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/stream/str.h>
#include <util/string/escape.h>
#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/parser/lexer_common/lexer.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>

#include <utility>

namespace NKikimr {
namespace {

void CheckLiteralRoundTrip(NSQLTranslation::ILexer& lexer, TStringBuf value) {
    const auto literal = QuoteYqlStringLiteral(value);
    UNIT_ASSERT_C(literal.StartsWith('\'') && literal.EndsWith('\''), EscapeC(literal));

    NSQLTranslation::TParsedTokenList tokens;
    NYql::TIssues issues;
    UNIT_ASSERT_C(NSQLTranslation::Tokenize(lexer, literal, "literal", tokens, issues, /* maxErrors */ 10), issues.ToString());
    UNIT_ASSERT_VALUES_EQUAL_C(tokens.size(), 2, EscapeC(literal));
    UNIT_ASSERT_VALUES_EQUAL_C(tokens.front().Name, "STRING_VALUE", EscapeC(literal));
    UNIT_ASSERT_VALUES_EQUAL(tokens.front().Content, literal);
    UNIT_ASSERT_VALUES_EQUAL(tokens.back().Name, "EOF");

    const auto atom = TStringBuf(tokens.front().Content).SubStr(1);
    TString decoded;
    TStringOutput out(decoded);
    size_t consumed = 0;
    const auto status = NYql::UnescapeArbitraryAtom(atom, '\'', &out, &consumed);
    UNIT_ASSERT_C(status == NYql::EUnescapeResult::OK, NYql::UnescapeResultToString(status) << " for " << EscapeC(literal));
    UNIT_ASSERT_VALUES_EQUAL_C(consumed, atom.size(), EscapeC(literal));
    UNIT_ASSERT_VALUES_EQUAL_C(decoded, value, EscapeC(literal));
}

Y_UNIT_TEST_SUITE(YqlStringLiteral) {
    Y_UNIT_TEST(ExactSpelling) {
        const auto lexer = NSQLTranslationV1::MakeAntlr4LexerFactory()->MakeLexer();
        const std::pair<TStringBuf, TStringBuf> cases[] = {
            { TStringBuf{}, "''" },
            { "", "''" },
            { "reader", "'reader'" },
            { "O'Brien", R"('O\'Brien')" },
            { "''", R"('\'\'')" },
            { "\"", R"('\"')" },
            { "\\", R"('\\')" },
            { "\\'", R"('\\\'')" },
            { R"(\x27)", R"('\\x27')" },
            { "\a\b\f\n\r\t\v", R"('\a\b\f\n\r\t\v')" },
            { TStringBuf("a\0b", /* size */ 3), R"('a\x00b')" },
            { "é😀", R"('\u00E9\U0001F600')" },
            { "\xFF", R"('\xFF')" },
        };
        for (const auto& [value, expected] : cases) {
            UNIT_ASSERT_VALUES_EQUAL_C(QuoteYqlStringLiteral(value), expected, EscapeC(value));
            CheckLiteralRoundTrip(*lexer, value);
        }
    }

    Y_UNIT_TEST(LexerAndDecoderRoundTrip) {
        const auto lexer = NSQLTranslationV1::MakeAntlr4LexerFactory()->MakeLexer();
        for (const TStringBuf value :
            { "ключ😀", R"(\x27\u0027\047)", "\n--!ansi_lexer\n", "\xe0\x80\x80", "\xed\xa0\x80", "\xf4\x90\x80\x80" }) {
            CheckLiteralRoundTrip(*lexer, value);
        }

        for (size_t count = 0; count <= 16; ++count) {
            const TString slashes(count, '\\');
            CheckLiteralRoundTrip(*lexer, slashes);
            CheckLiteralRoundTrip(*lexer, slashes + "'; SELECT 1; --");
        }

        TString allBytes;
        allBytes.reserve(256);
        for (unsigned first = 0; first < 256; ++first) {
            const char byte = static_cast<char>(first);
            allBytes.push_back(byte);
            CheckLiteralRoundTrip(*lexer, TStringBuf(&byte, /* size */ 1));

            for (unsigned second = 0; second < 256; ++second) {
                const char pair[] = { byte, static_cast<char>(second) };
                CheckLiteralRoundTrip(*lexer, TStringBuf(pair, sizeof(pair)));
            }
        }

        CheckLiteralRoundTrip(*lexer, allBytes);
    }
}

}   // namespace
}   // namespace NKikimr
