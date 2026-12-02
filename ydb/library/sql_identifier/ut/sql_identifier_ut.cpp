#include <ydb/library/sql_identifier/sql_identifier.h>
#include <ydb/library/sql_identifier/yql/sql_identifier.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/string/escape.h>
#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/antlr4_ansi/lexer.h>

namespace NKikimr {
namespace {

void CheckSingleIdentifier(NSQLTranslation::ILexer& lexer, const TString& quoted) {
    const TString query = TStringBuilder() << "SELECT " << quoted << " FROM input_table; SELECT 42;";
    NSQLTranslation::TParsedTokenList tokens;
    NYql::TIssues issues;
    UNIT_ASSERT_C(NSQLTranslation::Tokenize(lexer, query, "identifier", tokens, issues, 10), issues.ToString());

    TVector<TString> names;
    names.reserve(tokens.size());
    for (const auto& token : tokens) {
        if (token.Name == "WS") {
            continue;
        }

        names.push_back(token.Name);
        if (token.Name == "ID_QUOTED") {
            UNIT_ASSERT_VALUES_EQUAL(token.Content, quoted);
        }
    }

    static const TVector<TString> expected = { "SELECT", "ID_QUOTED", "FROM", "ID_PLAIN", "SEMICOLON", "SELECT", "DIGITS", "SEMICOLON", "EOF" };
    UNIT_ASSERT_VALUES_EQUAL(names, expected);
}

void CheckYqlDecoding(TStringBuf quoted, TStringBuf name) {
    TString decoded;
    TStringOutput out(decoded);
    const auto atom = quoted.SubStr(1);
    size_t consumed = 0;
    const auto status = NYql::UnescapeArbitraryAtom(atom, '`', &out, &consumed);
    UNIT_ASSERT_C(status == NYql::EUnescapeResult::OK, NYql::UnescapeResultToString(status) << " for " << EscapeC(name));
    UNIT_ASSERT_VALUES_EQUAL(consumed, atom.size());
    UNIT_ASSERT_VALUES_EQUAL_C(decoded, name, EscapeC(name));
}

void CheckRoundTrip(NSQLTranslation::ILexer& lexer, TStringBuf name) {
    const TString quoted = QuoteYqlIdentifier(name);
    CheckSingleIdentifier(lexer, quoted);
    CheckYqlDecoding(quoted, name);

    const TString legacy = QuoteYqlIdentifierEscapeC(name);
    CheckSingleIdentifier(lexer, legacy);
    UNIT_ASSERT_VALUES_EQUAL_C(UnescapeC(TStringBuf(legacy).SubStr(1, legacy.size() - 2)), name, EscapeC(name));

    // EscapeC can emit one-digit octal escapes for bytes 0 through 7. YQL requires three octal digits.
    if (name.find_first_of(TStringBuf("\0\1\2\3\4\5\6\7", 8)) == TStringBuf::npos) {
        CheckYqlDecoding(legacy, name);
    }
}

Y_UNIT_TEST_SUITE(SqlIdentifier) {
    Y_UNIT_TEST(ExactSpelling) {
        const struct {
            TStringBuf Name;
            TStringBuf Yql;
            TStringBuf Legacy;
        } cases[] = {
            { "", "``", "``" },
            { "select", "`select`", "`select`" },
            { "a`b", "`a``b`", "`a\\`b`" },
            { "\\`", R"(`\\```)", R"(`\\\``)" },
            { "\"\\\r\n\t", R"(`\"\\\r\n\t`)", R"(`\"\\\r\n\t`)" },
            { TStringBuf("\0", 1), R"(`\x00`)", R"(`\0`)" },
            { TStringBuf("\0007", 2), R"(`\x007`)", R"(`\0007`)" },
            { "\x01z", R"(`\x01z`)", R"(`\1z`)" },
            { R"(\1\7)", R"(`\\1\\7`)", R"(`\\1\\7`)" },
            { "\a\b\v\f", R"(`\a\b\v\f`)", R"(`\7\x08\x0B\x0C`)" },
            { "\033A", R"(`\x1BA`)", R"(`\033A`)" },
            { "??", "`??`", R"(`\x3F?`)" },
            { "/Root/bench`mark\\imdb/aka_name", R"(`/Root/bench``mark\\imdb/aka_name`)", R"(`/Root/bench\`mark\\imdb/aka_name`)" },
            { "/Remote/a`b\\c", R"(`/Remote/a``b\\c`)", R"(`/Remote/a\`b\\c`)" },
            { "index with spaces\\`\x01z", R"(`index with spaces\\``\x01z`)", R"(`index with spaces\\\`\1z`)" },
            { "é", R"(`\u00E9`)", R"(`\xC3\xA9`)" },
            { "😀", R"(`\U0001F600`)", R"(`\xF0\x9F\x98\x80`)" },
            { "\xFF", R"(`\xFF`)", R"(`\xFF`)" },
        };

        for (const auto& item : cases) {
            UNIT_ASSERT_VALUES_EQUAL_C(QuoteYqlIdentifier(item.Name), item.Yql, EscapeC(item.Name));
            UNIT_ASSERT_VALUES_EQUAL_C(QuoteYqlIdentifierEscapeC(item.Name), item.Legacy, EscapeC(item.Name));
        }
    }

    Y_UNIT_TEST(LexerAndDecoderRoundTrip) {
        for (const auto& factory : { NSQLTranslationV1::MakeAntlr4LexerFactory(), NSQLTranslationV1::MakeAntlr4AnsiLexerFactory() }) {
            const auto lexer = factory->MakeLexer();
            for (const TStringBuf name : { "", "normal", "select", "column with spaces", "a`b", "``", "ends-with-\\",
                     "` FROM input_table; SELECT 123; --", "'\"; -- /* */", "line\n\r\t--!ansi_lexer\nSELECT 123;", R"(\x60\u0060\140)",
                     "?"
                     "?/`", "ключ", "😀", "\xe0\x80\x80", "\xed\xa0\x80", "\xf4\x90\x80\x80" }) {
                CheckRoundTrip(*lexer, name);
            }

            for (size_t count = 0; count <= 16; ++count) {
                CheckRoundTrip(*lexer, TStringBuilder() << TString(count, '\\') << "`; SELECT 123; --");
            }

            TString allBytes;
            allBytes.reserve(256);
            for (unsigned first = 0; first < 256; ++first) {
                const auto byte = static_cast<char>(first);
                allBytes.push_back(byte);
                CheckRoundTrip(*lexer, TStringBuf(&byte, 1));
                for (unsigned second = 0; second < 256; ++second) {
                    const char pair[] = { byte, static_cast<char>(second) };
                    CheckRoundTrip(*lexer, TStringBuf(pair, sizeof(pair)));
                }
            }

            CheckRoundTrip(*lexer, allBytes);
        }
    }
}

}   // namespace
}   // namespace NKikimr
