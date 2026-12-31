#include <ydb/library/sql_identifier/ansi_quoted.h>
#include <ydb/library/sql_identifier/sql_identifier.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/string/escape.h>
#include <util/string/printf.h>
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
    const auto decoded = UnquoteYqlIdentifier(quoted);
    UNIT_ASSERT_C(decoded, EscapeC(quoted));
    UNIT_ASSERT_VALUES_EQUAL_C(*decoded, name, EscapeC(quoted));
    CheckSingleIdentifier(lexer, quoted);
    CheckYqlDecoding(quoted, name);
}

Y_UNIT_TEST_SUITE(SqlIdentifier) {
    Y_UNIT_TEST(UnescapeAnsiQuotedTokens) {
        const std::pair<TStringBuf, TStringBuf> cases[] = {
            { "''", "" },
            { R"("")", "" },
            { "''''", "'" },
            { R"("""")", "\"" },
            { "'a''''b'", "a''b" },
            { R"("""a""""b""")", R"("a""b")" },
            { R"('it''s ""ключ""\n')", R"(it's ""ключ""\n)" },
            { R"("path\to''file")", R"(path\to''file)" },
        };

        for (const auto& [token, expected] : cases) {
            UNIT_ASSERT_VALUES_EQUAL_C(UnescapeAnsiQuoted(token), expected, token);
            if (token.StartsWith('\'')) {
                UNIT_ASSERT_VALUES_EQUAL_C(QuoteAnsiStringLiteral(expected), token, token);
            }
        }
    }

    Y_UNIT_TEST(AnsiStringLiteralLexerRoundTrip) {
        const auto lexer = NSQLTranslationV1::MakeAntlr4AnsiLexerFactory()->MakeLexer();
        const TStringBuf values[] = { "", R"(clé😀\xFF')", TStringBuf("a\0b", 3) };
        for (const TStringBuf value : values) {
            for (const TStringBuf suffix : { "", "u", "S", "y", "J", "p", "Pt", "pB", "PV" }) {
                const TString literal = QuoteAnsiStringLiteral(value) + suffix;
                NSQLTranslation::TParsedTokenList tokens;
                NYql::TIssues issues;
                UNIT_ASSERT_C(NSQLTranslation::Tokenize(*lexer, literal, "literal", tokens, issues, 10), issues.ToString());
                UNIT_ASSERT_VALUES_EQUAL(tokens.size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(tokens.front().Name, "STRING_VALUE");
                UNIT_ASSERT_VALUES_EQUAL(tokens.front().Content, literal);
                UNIT_ASSERT_VALUES_EQUAL_C(UnescapeAnsiQuoted(tokens.front().Content), value, EscapeC(literal));
            }
        }
    }

    Y_UNIT_TEST(UnescapeAnsiQuotedEveryAsciiByte) {
        for (const char quote : { '\'', '"' }) {
            for (unsigned byte = 0; byte < 128; ++byte) {
                const char value = static_cast<char>(byte);
                TString token(/* n */ 1, quote);
                token.append(value == quote ? 2 : 1, value);
                token.push_back(quote);
                UNIT_ASSERT_VALUES_EQUAL_C(UnescapeAnsiQuoted(token), TString(/* n */ 1, value), byte);
                if (quote == '\'') {
                    UNIT_ASSERT_VALUES_EQUAL_C(QuoteAnsiStringLiteral(TStringBuf(&value, /* size */ 1)), token, byte);
                }
            }
        }
    }

    Y_UNIT_TEST(ExactSpelling) {
        const struct {
            TStringBuf Name;
            TStringBuf Expected;
        } cases[] = {
            { TStringBuf{}, "``" },
            { "", "``" },
            { "select", "`select`" },
            { "a`b", "`a``b`" },
            { "\\`", R"(`\x5C```)" },
            { "dir\\", R"(`dir\x5C`)" },
            { R"(dir\\)", R"(`dir\\\x5C`)" },
            { R"(a\\``b)", R"(`a\\\x5C````b`)" },
            { R"(\x5C`)", R"(`\\x5C```)" },
            { "\"\\\r\n\t", R"(`\"\\\r\n\t`)" },
            { TStringBuf("\0", 1), R"(`\x00`)" },
            { TStringBuf("\0007", 2), R"(`\x007`)" },
            { "\x01z", R"(`\x01z`)" },
            { R"(\1\7)", R"(`\\1\\7`)" },
            { "\a\b\v\f", R"(`\a\b\v\f`)" },
            { "\033A", R"(`\x1BA`)" },
            { "??", "`??`" },
            { "/Root/bench`mark\\imdb/aka_name", R"(`/Root/bench``mark\\imdb/aka_name`)" },
            { "/Remote/a`b\\c", R"(`/Remote/a``b\\c`)" },
            { "index with spaces\\`\x01z", R"(`index with spaces\x5C``\x01z`)" },
            { "é", R"(`\u00E9`)" },
            { "😀", R"(`\U0001F600`)" },
            { "\xFF", R"(`\xFF`)" },
        };

        for (const auto& item : cases) {
            UNIT_ASSERT_VALUES_EQUAL_C(QuoteYqlIdentifier(item.Name), item.Expected, EscapeC(item.Name));
            const auto decoded = UnquoteYqlIdentifier(item.Expected);
            UNIT_ASSERT_C(decoded, item.Expected);
            UNIT_ASSERT_VALUES_EQUAL_C(*decoded, item.Name, item.Expected);
        }
    }

    Y_UNIT_TEST(DecodeIdentifierTokens) {
        const std::pair<TStringBuf, TStringBuf> cases[] = {
            { "My_Table", "My_Table" },
            { "``", "" },
            { R"(`a``b\x21`)", "a`b!" },
            { R"("")", "" },
            { R"("ключ""😀\x21")", R"(ключ"😀\x21)" },
        };
        for (const auto& [token, expected] : cases) {
            const auto decoded = DecodeYqlIdentifier(token);
            UNIT_ASSERT_C(decoded, token);
            UNIT_ASSERT_VALUES_EQUAL_C(*decoded, expected, token);
        }

        UNIT_ASSERT(!DecodeYqlIdentifier(R"(`\xgg`)"));
    }

    Y_UNIT_TEST(UnquoteAlternateSpellings) {
        const std::pair<TStringBuf, TStringBuf> cases[] = {
            { R"(`a\`b`)", "a`b" },
            { R"(`a\140b`)", "a`b" },
            { R"(`a\x60b`)", "a`b" },
            { R"(`a\u0060b`)", "a`b" },
            { R"(`a\U00000060b`)", "a`b" },
            { R"(`\0007`)", TStringBuf("\0007", /* size */ 2) },
            { "`Ключ😀`", "Ключ😀" },
        };
        for (const auto& [quoted, name] : cases) {
            const auto decoded = UnquoteYqlIdentifier(quoted);
            UNIT_ASSERT_C(decoded, quoted);
            UNIT_ASSERT_VALUES_EQUAL_C(*decoded, name, quoted);
        }
    }

    Y_UNIT_TEST(UnquoteEveryEscapedByte) {
        for (unsigned byte = 0; byte < 256; ++byte) {
            for (const auto& quoted : { Sprintf("`\\x%02X`", byte), Sprintf("`\\%03o`", byte) }) {
                const auto decoded = UnquoteYqlIdentifier(quoted);
                UNIT_ASSERT_C(decoded, quoted);
                UNIT_ASSERT_VALUES_EQUAL_C(*decoded, TString(/* n */ 1, static_cast<char>(byte)), quoted);
            }
        }
    }

    Y_UNIT_TEST(UnquoteMalformedTokens) {
        for (TStringBuf token :
            { "", "unquoted", "'name'", "\"name\"", "`", "`open", "close`", "```", "`a`suffix`", "`a` `b`", "`a`; SELECT 1; --`", R"(`a\`)",
                R"(`\00`)", R"(`\3z1`)", R"(`\x0`)", R"(`\xgg`)", R"(`\u123`)", R"(`\uD800`)", R"(`\U00110000`)" }) {
            UNIT_ASSERT_C(!UnquoteYqlIdentifier(token), EscapeC(token));
        }
    }

    Y_UNIT_TEST(UnquoteInvalidUtf8Source) {
        const TStringBuf tokens[] = { "`\xff`", "`\x80`", "`\xe2\x82`", "`\xc0\x80`", "`\xed\xa0\x80`", "`\xf4\x90\x80\x80`",
            TStringBuf("`a\0\xff`", 5) };
        for (const TStringBuf token : tokens) {
            UNIT_ASSERT_C(!UnquoteYqlIdentifier(token), EscapeC(token));
        }

        const auto decoded = UnquoteYqlIdentifier(R"(`clé\xFF`)");
        UNIT_ASSERT(decoded);
        UNIT_ASSERT_VALUES_EQUAL(*decoded, "clé\xff");
    }

    Y_UNIT_TEST(UnquoteAfterInteriorBacktick) {
        TString token = "`a`?b`";

        for (unsigned byte = 0; byte < 256; ++byte) {
            token[3] = static_cast<char>(byte);
            const auto decoded = UnquoteYqlIdentifier(token);

            if (byte == '`') {
                UNIT_ASSERT_C(decoded, EscapeC(token));
                UNIT_ASSERT_VALUES_EQUAL(*decoded, "a`b");
            } else {
                UNIT_ASSERT_C(!decoded, EscapeC(token));
            }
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
