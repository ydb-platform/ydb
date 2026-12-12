#include "fulltext.h"
#include "fulltext_query.h"
#include "superlemmer.h"

#include <contrib/libs/re2/re2/unicode_casefold.h>
#include <contrib/libs/snowball/include/libstemmer.h>

#include <util/charset/unidata.h>
#include <util/charset/utf8.h>
#include <util/generic/hash_set.h>
#include <util/generic/xrange.h>
#include <util/string/join.h>
#include <util/string/strip.h>
#include <util/string/vector.h>

#include <algorithm>
#include <array>
#include <memory>

namespace NKikimr::NFulltext {

namespace {

    bool ValidateSettingInRange(const TString& name, i32 value, i32 minValue, i32 maxValue, TString& error) {
        if (minValue <= value && value <= maxValue) {
            return true;
        }

        error = TStringBuilder() << "Invalid " << name << ": " << value << " should be between " << minValue << " and " << maxValue;
        return false;
    };

    Ydb::Table::FulltextIndexSettings::Tokenizer ParseTokenizer(const TString& tokenizer_, TString& error) {
        const TString tokenizer = to_lower(tokenizer_);
        if (tokenizer == "whitespace")
            return Ydb::Table::FulltextIndexSettings::WHITESPACE;
        else if (tokenizer == "standard")
            return Ydb::Table::FulltextIndexSettings::STANDARD;
        else if (tokenizer == "alphanumeric")
            return Ydb::Table::FulltextIndexSettings::ALPHANUMERIC;
        else if (tokenizer == "keyword")
            return Ydb::Table::FulltextIndexSettings::KEYWORD;
        else {
            error = TStringBuilder() << "Invalid tokenizer: " << tokenizer_;
            return Ydb::Table::FulltextIndexSettings::TOKENIZER_UNSPECIFIED;
        }
    };

    i32 ParseInt32(const TString& name, const TString& value, TString& error) {
        i32 result = 0;
        if (!TryFromString(value, result) || result < 0) { // proto int32 fields with [(Ydb.value) = ">= 0"] annotation
            error = TStringBuilder() << "Invalid " << name << ": " << value;
        }
        return result;
    }

    bool ParseBool(const TString& name, const TString& value, TString& error) {
        bool result = false;
        if (!TryFromString(value, result)) {
            error = TStringBuilder() << "Invalid " << name << ": " << value;
        }
        return result;
    }

    bool ApplyAnalyzer(const TString& analyzer_, Ydb::Table::FulltextIndexSettings::Analyzers& analyzers, TString& error) {
        const TString analyzer = to_lower(analyzer_);
        if (analyzer == "standard") {
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            analyzers.set_use_filter_lowercase(true);
            analyzers.set_use_filter_stopwords(true);
        } else if (analyzer == "snowball") {
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            analyzers.set_use_filter_lowercase(true);
            analyzers.set_use_filter_stopwords(true);
            analyzers.set_use_filter_snowball(true);
        } else if (analyzer == "keyword") {
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::KEYWORD);
        } else {
            error = TStringBuilder() << "Invalid analyzer: " << analyzer_;
            return false;
        }
        return true;
    }

    const THashSet<TStringBuf>* GetStopwords(const TString& language) {
        static const THashSet<TStringBuf> English = {
            "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "is", "it",
            "no", "not", "of", "on", "or", "such", "that", "the", "their", "then", "there", "these", "they",
            "this", "to", "was", "will", "with"
        };
        static const THashSet<TStringBuf> Russian = {
            "а", "без", "более", "бы", "был", "была", "были", "было", "быть", "в", "вам", "вас", "весь",
            "во", "вот", "все", "всего", "всех", "вы", "где", "да", "даже", "для", "до", "его", "ее", "если",
            "есть", "еще", "же", "за", "здесь", "и", "из", "или", "им", "их", "к", "как", "ко", "когда",
            "кто", "ли", "либо", "мне", "может", "мы", "на", "надо", "наш", "не", "него", "нее", "нет", "ни",
            "них", "но", "ну", "о", "об", "однако", "он", "она", "они", "оно", "от", "очень", "по", "под",
            "при", "с", "со", "так", "также", "такой", "там", "те", "тем", "то", "того", "тоже", "той", "только",
            "том", "ты", "у", "уже", "хотя", "чего", "чей", "чем", "что", "чтобы", "чье", "чья", "эта", "эти", "это", "я"
        };

        if (language == "english") {
            return &English;
        }
        if (language == "russian") {
            return &Russian;
        }
        return nullptr;
    }

    TVector<TString> ParseLanguages(const TString& value) {
        TVector<TString> languages;
        THashSet<TString> seen;

        for (TString language : SplitString(value, ",")) {
            language = StripString(language);
            if (seen.insert(language).second) {
                languages.push_back(std::move(language));
            }
        }

        return languages;
    }

    enum class ELanguageScript : ui8 {
        Armenian,
        Cyrillic,
        Greek,
        Hebrew,
        Latin,
        Tamil,
    };

    constexpr ui32 ScriptBit(ELanguageScript script) {
        return 1u << static_cast<ui8>(script);
    }

    std::optional<ui32> GetSnowballLanguageScripts(const TString& language) {
        if (language == "armenian") {
            return ScriptBit(ELanguageScript::Armenian);
        }
        if (language == "english") {
            return ScriptBit(ELanguageScript::Latin);
        }
        if (language == "greek") {
            return ScriptBit(ELanguageScript::Greek);
        }
        if (language == "russian") {
            return ScriptBit(ELanguageScript::Cyrillic);
        }
        if (language == "tamil") {
            return ScriptBit(ELanguageScript::Tamil);
        }
        if (language == "yiddish") {
            return ScriptBit(ELanguageScript::Hebrew);
        }
        return std::nullopt;
    }

    std::optional<ELanguageScript> GetCharacterScript(wchar32 c) {
        if (c >= 0x0530 && c <= 0x058F) {
            return ELanguageScript::Armenian;
        }
        if ((c >= 0x0370 && c <= 0x03FF) || (c >= 0x1F00 && c <= 0x1FFF)) {
            return ELanguageScript::Greek;
        }
        if ((c >= 0x0590 && c <= 0x05FF) || (c >= 0xFB1D && c <= 0xFB4F)) {
            return ELanguageScript::Hebrew;
        }
        if ((c >= 0x0041 && c <= 0x005A) || (c >= 0x0061 && c <= 0x007A) ||
            (c >= 0x00C0 && c <= 0x024F) || (c >= 0x1E00 && c <= 0x1EFF) ||
            (c >= 0x2C60 && c <= 0x2C7F) || (c >= 0xA720 && c <= 0xA7FF) ||
            (c >= 0xAB30 && c <= 0xAB6F))
        {
            return ELanguageScript::Latin;
        }
        if ((c >= 0x0400 && c <= 0x052F) || (c >= 0x1C80 && c <= 0x1C8F) ||
            (c >= 0x2DE0 && c <= 0x2DFF) || (c >= 0xA640 && c <= 0xA69F))
        {
            return ELanguageScript::Cyrillic;
        }
        if (c >= 0x0B80 && c <= 0x0BFF) {
            return ELanguageScript::Tamil;
        }
        return std::nullopt;
    }

    std::optional<ELanguageScript> DetectWordScript(const TString& word) {
        const unsigned char* ptr = reinterpret_cast<const unsigned char*>(word.data());
        const unsigned char* end = ptr + word.size();
        while (ptr < end) {
            wchar32 symbol;
            size_t symbolBytes = 0;
            if (SafeReadUTF8Char(symbol, symbolBytes, ptr, end) != RECODE_OK) {
                return std::nullopt;
            }
            if (const auto script = GetCharacterScript(symbol)) {
                return script;
            }
            ptr += symbolBytes;
        }
        return std::nullopt;
    }

    struct TSnowballStemmerDeleter {
        void operator()(sb_stemmer* stemmer) const {
            sb_stemmer_delete(stemmer);
        }
    };

    using TSnowballStemmerPtr = std::unique_ptr<sb_stemmer, TSnowballStemmerDeleter>;

    struct TSnowballStemmer {
        TString Language;
        ui32 Scripts;
        TSnowballStemmerPtr Stemmer;
    };

    TSnowballStemmerPtr MakeSnowballStemmer(const TString& language) {
        TSnowballStemmerPtr stemmer(sb_stemmer_new(language.c_str(), nullptr));
        if (Y_UNLIKELY(!stemmer)) {
            ythrow yexception() << "sb_stemmer_new returned nullptr";
        }
        return stemmer;
    }

    TSnowballStemmer& GetSnowballStemmer(const TString& language) {
        static thread_local std::array<TSnowballStemmer, 6> Stemmers = {{
            {"armenian", ScriptBit(ELanguageScript::Armenian), MakeSnowballStemmer("armenian")},
            {"english", ScriptBit(ELanguageScript::Latin), MakeSnowballStemmer("english")},
            {"greek", ScriptBit(ELanguageScript::Greek), MakeSnowballStemmer("greek")},
            {"russian", ScriptBit(ELanguageScript::Cyrillic), MakeSnowballStemmer("russian")},
            {"tamil", ScriptBit(ELanguageScript::Tamil), MakeSnowballStemmer("tamil")},
            {"yiddish", ScriptBit(ELanguageScript::Hebrew), MakeSnowballStemmer("yiddish")},
        }};

        const auto stemmer = std::find_if(Stemmers.begin(), Stemmers.end(), [&](const auto& item) {
            return item.Language == language;
        });
        if (stemmer != Stemmers.end()) {
            return *stemmer;
        }

        ythrow yexception() << "language is not supported by snowball";
    }

    void ApplySnowball(sb_stemmer& stemmer, TString& token) {
        const sb_symbol* stemmed = sb_stemmer_stem(
            &stemmer,
            reinterpret_cast<const sb_symbol*>(token.data()),
            token.size()
        );
        if (Y_UNLIKELY(stemmed == nullptr)) {
            ythrow yexception() << "unable to allocate memory for sb_stemmer_stem result";
        }

        const size_t resultLength = sb_stemmer_length(&stemmer);
        token = std::string(reinterpret_cast<const char*>(stemmed), resultLength);
    }

    inline bool IsNonStandard(wchar32 c) {
        return !IsAlphabetic(c) && !IsDecdigit(c);
    }

    void Tokenize(const TStringBuf text, TVector<TString>& tokens, auto isDelimiter) {
        const unsigned char* ptr = (const unsigned char*)text.data();
        const unsigned char* end = ptr + text.size();

        while (ptr < end) {
            wchar32 symbol;
            size_t symbolBytes = 0;

            while (ptr < end) { // skip delimiters
                if (SafeReadUTF8Char(symbol, symbolBytes, ptr, end) != RECODE_OK) {
                    tokens.clear();
                    return;
                }
                if (!isDelimiter(symbol)) {
                    break;
                }
                ptr += symbolBytes;
            }
            if (ptr >= end) {
                break;
            }

            const unsigned char* tokenPtr = ptr;
            while (ptr < end) { // read token
                if (SafeReadUTF8Char(symbol, symbolBytes, ptr, end) != RECODE_OK) {
                    tokens.clear();
                    return;
                }
                if (isDelimiter(symbol)) {
                    break;
                }
                ptr += symbolBytes;
            }
            tokens.emplace_back((const char*)tokenPtr, ptr - tokenPtr);
        }
    }

    // --- Lucene StandardTokenizer character classification (UAX#29-based) ---

    inline bool IsHangulScript(wchar32 c) {
        return IsHangulLeading(c) || IsHangulVowel(c) || IsHangulTrailing(c)
            || (c >= 0xAC00 && c <= 0xD7A3)     // Hangul Syllables
            || (c >= 0x3130 && c <= 0x318F)     // Hangul Compatibility Jamo
            || (c >= 0xA960 && c <= 0xA97F)     // Hangul Jamo Extended-A
            || (c >= 0xD7B0 && c <= 0xD7FF);    // Hangul Jamo Extended-B
    }

    inline bool IsSouthEastAsian(wchar32 c) {
        // LB:Complex_Context — Thai, Lao, Myanmar, Khmer
        return (c >= 0x0E01 && c <= 0x0E5B)     // Thai
            || (c >= 0x0E81 && c <= 0x0EDF)     // Lao
            || (c >= 0x1000 && c <= 0x109F)     // Myanmar
            || (c >= 0x1780 && c <= 0x17FF)     // Khmer
            || (c >= 0x19E0 && c <= 0x19FF)     // Khmer Symbols
            || (c >= 0xAA60 && c <= 0xAA7F)     // Myanmar Extended-A
            || (c >= 0xA9E0 && c <= 0xA9FF);    // Myanmar Extended-B
    }

    inline bool IsExtendNumLet(wchar32 c) {
        // WB:ExtendNumLet — Pc (Connector_Punctuation) category
        return c == '_'
            || c == 0x203F || c == 0x2040 || c == 0x2054
            || c == 0xFE33 || c == 0xFE34
            || (c >= 0xFE4D && c <= 0xFE4F)
            || c == 0xFF3F;
    }

    inline bool IsExtendOrFormat(wchar32 c) {
        // WB:Extend + WB:Format + ZWJ — transparent inside tokens
        return IsJoinCntrl(c) || IsCombining(c) || IsFormatCntrl(c) || c == 0x200D;
    }

    inline bool IsMidLetterChar(wchar32 c) {
        // WB:MidLetter ∪ WB:MidNumLet ∪ WB:SingleQuote (valid between letters)
        switch (c) {
            case 0x0027: // APOSTROPHE
            case 0x002E: // FULL STOP
            case 0x003A: // COLON
            case 0x00B7: // MIDDLE DOT
            case 0x0387: // GREEK ANO TELEIA
            case 0x05F4: // HEBREW PUNCTUATION GERSHAYIM
            case 0x2018: // LEFT SINGLE QUOTATION MARK
            case 0x2019: // RIGHT SINGLE QUOTATION MARK
            case 0x2024: // ONE DOT LEADER
            case 0x2027: // HYPHENATION POINT
            case 0xFE13: // PRESENTATION FORM FOR VERTICAL COLON
            case 0xFE52: // SMALL FULL STOP
            case 0xFE55: // SMALL COLON
            case 0xFF07: // FULLWIDTH APOSTROPHE
            case 0xFF0E: // FULLWIDTH FULL STOP
            case 0xFF1A: // FULLWIDTH COLON
                return true;
            default:
                return false;
        }
    }

    inline bool IsMidNumberChar(wchar32 c) {
        // WB:MidNum ∪ WB:MidNumLet ∪ WB:SingleQuote (valid between digits)
        switch (c) {
            case 0x0027: // APOSTROPHE
            case 0x002C: // COMMA
            case 0x002E: // FULL STOP
            case 0x003B: // SEMICOLON
            case 0x037E: // GREEK QUESTION MARK
            case 0x0589: // ARMENIAN FULL STOP
            case 0x060C: // ARABIC COMMA
            case 0x060D: // ARABIC DATE SEPARATOR
            case 0x066C: // ARABIC THOUSANDS SEPARATOR
            case 0x07F8: // NKO COMMA
            case 0x2018: // LEFT SINGLE QUOTATION MARK
            case 0x2019: // RIGHT SINGLE QUOTATION MARK
            case 0x2024: // ONE DOT LEADER
            case 0x2044: // FRACTION SLASH
            case 0xFE10: // PRESENTATION FORM FOR VERTICAL COMMA
            case 0xFE50: // SMALL COMMA
            case 0xFE52: // SMALL FULL STOP
            case 0xFF07: // FULLWIDTH APOSTROPHE
            case 0xFF0C: // FULLWIDTH COMMA
            case 0xFF0E: // FULLWIDTH FULL STOP
            case 0xFF1B: // FULLWIDTH SEMICOLON
                return true;
            default:
                return false;
        }
    }

    inline bool IsHebrew(wchar32 c) {
        return c >= 0x0590 && c <= 0x05FF; // Primary Hebrew Block
    }

    inline bool IsKatakanaOrSymbol(wchar32 c) {
        return IsKatakana(c) ||
            c >= 0x3000 && c <= 0x303F; // CJK Symbols and Punctuation
    }

    // Alphabetic letter excluding script-specific types handled separately
    inline bool IsALetter(wchar32 c) {
        return IsAlphabetic(c)
            && !IsKatakanaOrSymbol(c) && !IsHiragana(c) && !IsIdeographic(c)
            && !IsHangulScript(c) && !IsSouthEastAsian(c);
    }

    bool HasStableLikeFold(re2::Rune symbol) {
        re2::Rune current = symbol;
        do {
            const auto* fold = re2::LookupCaseFold(re2::unicode_casefold, re2::num_unicode_casefold, current);
            if (!fold || current < fold->lo) {
                return true;
            }
            const auto next = re2::ApplyFold(fold, current);
            if (next == current) {
                return true;
            }
            // All variants must tokenize alike before lowercasing. Plain letters
            // have the same behavior in each supported tokenizer.
            if (!IsALetter(current) || IsExtendOrFormat(current) || IsHebrew(current) ||
                ToLower(current) != ToLower(next))
            {
                return false;
            }
            current = next;
        } while (current != symbol);
        return true;
    }

    std::optional<TString> MakeFoldSafeLikePattern(TStringBuf pattern, char escape) {
        if (static_cast<unsigned char>(escape) > 0x7f) {
            return std::nullopt;
        }
        TString result;
        result.reserve(pattern.size());
        const auto* data = reinterpret_cast<const unsigned char*>(pattern.data());
        for (size_t i = 0; i < pattern.size();) {
            const size_t start = i;
            if (pattern[i] == escape && ++i == pattern.size()) {
                break;
            }
            wchar32 symbol;
            size_t bytes = 0;
            if (SafeReadUTF8Char(symbol, bytes, data + i, data + pattern.size()) != RECODE_OK) {
                return std::nullopt;
            }
            i += bytes;
            if (HasStableLikeFold(symbol)) {
                result.append(pattern.data() + start, i - start);
            } else {
                // A wildcard leaves only terms guaranteed for every matching spelling.
                result.push_back('%');
            }
        }
        return result;
    }

    // Simplified Lucene StandardTokenizer (UAX#29 word break rules).
    // Token types: ALPHANUM (letters+digits with mid-connectors), NUM (digits),
    //   KATAKANA (sequences), HANGUL (sequences), IDEOGRAPHIC (single),
    //   HIRAGANA (single), SOUTHEAST_ASIAN (sequences).
    // Emoji sequences are not tokenized (skipped).
    void TokenizeStandard(const TStringBuf text, TVector<TString>& tokens, const std::unordered_set<wchar32>& ignoredDelimiter) {
        const ui8* p = (const ui8*)text.data();
        const ui8* end = p + text.size();

        auto tryRead = [&](const ui8* at, wchar32& c, size_t& n) -> bool {
            if (at >= end) {
                return false;
            }
            return SafeReadUTF8Char(c, n, at, end) == RECODE_OK;
        };

        auto isLetter = [&](wchar32 c) {
            return IsALetter(c) || !ignoredDelimiter.empty() && ignoredDelimiter.contains(c);
        };

        wchar32 c;
        size_t n;

        auto trySingleChar = [&](auto check) {
            if (check(c)) {
                const ui8* s = p;
                p += n;
                while (tryRead(p, c, n) && IsExtendOrFormat(c)) {
                    p += n;
                }
                tokens.emplace_back((const char*)s, p - s);
                return true;
            }
            return false;
        };

        auto tryMultiChar = [&](auto check) {
            if (check(c)) {
                const ui8* s = p;
                p += n;
                while (tryRead(p, c, n) && (check(c) || IsExtendOrFormat(c))) {
                    p += n;
                }
                tokens.emplace_back((const char*)s, p - s);
                return true;
            }
            return false;
        };

        while (p < end) {
            if (!tryRead(p, c, n)) {
                tokens.clear();
                return;
            }
            if (IsExtendOrFormat(c)) {
                p += n;
                continue;
            }

            // Alphanumeric token (with mid-letter/mid-number connectors)
            if (isLetter(c) || IsDecdigit(c) || IsExtendNumLet(c)) {
                enum EPrev { LETTER, DIGIT, NEITHER, MID_LETTER, MID_DIGIT, HEBREW };
                const ui8* s = p;
                EPrev prev = IsHebrew(c) ? HEBREW : isLetter(c) ? LETTER : IsDecdigit(c) ? DIGIT : NEITHER;
                bool hasContent = (prev != NEITHER);
                bool joined = false;
                p += n;
                const ui8* safeEnd = p;

                while (p < end) {
                    if (!tryRead(p, c, n)) {
                        tokens.clear();
                        return;
                    }
                    if (IsExtendOrFormat(c)) {
                        p += n;
                        safeEnd = p;
                        joined = c == 0x200D; // ZWJ
                        continue;
                    }
                    if (isLetter(c)) {
                        p += n;
                        prev = IsHebrew(c) ? HEBREW : LETTER;
                        safeEnd = p;
                        hasContent = true;
                    } else if (prev == HEBREW && c == '\'') {
                        p += n;
                        safeEnd = p;
                        prev = LETTER;
                    } else if (prev == HEBREW && c == '\"') {
                        size_t n2;
                        if (tryRead(p + n, c, n2) && IsHebrew(c)) {
                            p += n + n2;
                            safeEnd = p;
                        }
                        prev = LETTER;
                    } else if (IsDecdigit(c)) {
                        p += n;
                        prev = DIGIT;
                        safeEnd = p;
                        hasContent = true;
                    } else if (IsExtendNumLet(c)) {
                        p += n;
                        safeEnd = p;
                        if (prev == DIGIT) {
                            prev = MID_DIGIT;
                        } else if (prev == LETTER) {
                            prev = MID_LETTER;
                        }
                    } else if (prev != HEBREW && prev != LETTER && prev != DIGIT && IsKatakanaOrSymbol(c)) {
                        p += n;
                        safeEnd = p;
                        prev = NEITHER;
                        hasContent = true;
                    } else if ((prev == LETTER || prev == MID_LETTER) && IsMidLetterChar(c)) {
                        // Lookahead past connector + extend/format chars
                        const ui8* q = p + n;
                        wchar32 c2;
                        size_t n2;
                        while (tryRead(q, c2, n2) && IsExtendOrFormat(c2)) {
                            q += n2;
                        }
                        if (tryRead(q, c2, n2) && isLetter(c2)) {
                            p = q + n2;
                            prev = LETTER;
                            safeEnd = p;
                        } else {
                            break;
                        }
                    } else if ((prev == DIGIT || prev == MID_DIGIT) && IsMidNumberChar(c)) {
                        const ui8* q = p + n;
                        wchar32 c2;
                        size_t n2;
                        while (tryRead(q, c2, n2) && IsExtendOrFormat(c2)) {
                            q += n2;
                        }
                        if (tryRead(q, c2, n2) && IsDecdigit(c2)) {
                            p = q + n2;
                            prev = DIGIT;
                            safeEnd = p;
                        } else {
                            break;
                        }
                    } else if (joined && !IsWhitespace(c)) {
                        p += n;
                        safeEnd = p;
                    } else {
                        break;
                    }
                    joined = false;
                }

                if (hasContent) {
                    tokens.emplace_back((const char*)s, safeEnd - s);
                }
                p = safeEnd;
                continue;
            }

            // Single-character token types
            if (trySingleChar(IsIdeographic)) {
                continue;
            }
            if (trySingleChar(IsHiragana)) {
                continue;
            }

            // Sequence token types
            if (IsKatakanaOrSymbol(c)) {
                const ui8* s = p;
                p += n;
                while (tryRead(p, c, n) && (IsKatakanaOrSymbol(c) || IsExtendOrFormat(c) || IsExtendNumLet(c))) {
                    p += n;
                }
                tokens.emplace_back((const char*)s, p - s);
                continue;
            }
            if (tryMultiChar(IsHangulScript)) {
                continue;
            }
            if (tryMultiChar(IsSouthEastAsian)) {
                continue;
            }

            // Other characters (whitespace, punctuation, emoji, etc.) — skip
            p += n;
        }
    }

    TVector<TString> Tokenize(const TStringBuf text, const Ydb::Table::FulltextIndexSettings::Tokenizer& tokenizer, const std::unordered_set<wchar32> ignoredDelimiter) {
        TVector<TString> tokens;
        switch (tokenizer) {
            case Ydb::Table::FulltextIndexSettings::WHITESPACE:
                Tokenize(text, tokens, [&ignoredDelimiter](const wchar32 c) {
                    return !ignoredDelimiter.empty() && ignoredDelimiter.contains(c)
                        ? false
                        : IsWhitespace(c);
                });
                break;
            case Ydb::Table::FulltextIndexSettings::ALPHANUMERIC:
                Tokenize(text, tokens, [&ignoredDelimiter](const wchar32 c) {
                    return !ignoredDelimiter.empty() && ignoredDelimiter.contains(c)
                        ? false
                        : IsNonStandard(c);
                });
                break;
            case Ydb::Table::FulltextIndexSettings::STANDARD:
                TokenizeStandard(text, tokens, ignoredDelimiter);
                break;
            case Ydb::Table::FulltextIndexSettings::KEYWORD:
                if (UTF8Detect(text) != NotUTF8) {
                    tokens.push_back(TString(text));
                }
                break;
            default:
                Y_ENSURE(false, TStringBuilder() << "Invalid tokenizer: " << static_cast<int>(tokenizer));
        }
        return tokens;
    }

    size_t GetLengthUTF8(const TString& token) {
        const unsigned char* ptr = (const unsigned char*)token.data();
        const unsigned char* end = ptr + token.size();
        size_t length = 0;
        wchar32 symbol;
        size_t symbolBytes = 0;

        while (ptr < end) {
            if (SafeReadUTF8Char(symbol, symbolBytes, ptr, end) != RECODE_OK) {
                Y_ASSERT(false); // should be dropped during tokenize
                return 0;
            }
            length++;
            ptr += symbolBytes;
        }

        return length;
    }

    bool HasUncertainHebrewPrefix(TStringBuf text) {
        // A preceding mid-letter connector can put a Hebrew letter in the LETTER
        // state instead of HEBREW, changing how quotes or punctuation after a ZWJ tokenize.
        if (text.find_first_of("\"'") == TStringBuf::npos && text.find("\u200D") == TStringBuf::npos) {
            return false;
        }
        const auto* ptr = reinterpret_cast<const unsigned char*>(text.data());
        const auto* end = ptr + text.size();
        while (ptr < end) {
            wchar32 symbol;
            size_t bytes = 0;
            if (SafeReadUTF8Char(symbol, bytes, ptr, end) != RECODE_OK) {
                return false;
            }
            if (IsHebrew(symbol)) {
                return true;
            }
            if (IsALetter(symbol) || IsDecdigit(symbol) || (IsWhitespace(symbol) && !IsKatakanaOrSymbol(symbol))) {
                return false;
            }
            ptr += bytes;
        }
        return false;
    }

    bool ValidateSettings(const Ydb::Table::FulltextIndexSettings::Analyzers& settings, TString& error) {
        if (!settings.has_tokenizer() || settings.tokenizer() == Ydb::Table::FulltextIndexSettings::TOKENIZER_UNSPECIFIED) {
            error = "tokenizer should be set";
            return false;
        }

        if (settings.use_filter_snowball() && settings.use_filter_superlemmer()) {
            error = "cannot set use_filter_snowball and use_filter_superlemmer at the same time";
            return false;
        }
        const auto languages = ParseLanguages(settings.language());
        if (settings.use_filter_snowball()) {
            if (settings.use_filter_ngram() || settings.use_filter_edge_ngram()) {
                error = "cannot set use_filter_snowball with use_filter_ngram or use_filter_edge_ngram at the same time";
                return false;
            }

            if (!settings.has_language()) {
                error = "language required when use_filter_snowball is set";
                return false;
            }

            ui32 scripts = 0;
            for (const auto& language : languages) {
                const auto languageScripts = GetSnowballLanguageScripts(language);
                if (!languageScripts) {
                    error = "language is not supported by snowball";
                    return false;
                }
                if (scripts & *languageScripts) {
                    error = "snowball cannot detect a word language when configured languages use the same script";
                    return false;
                }
                scripts |= *languageScripts;
            }
        }

        if (settings.use_filter_superlemmer()) {
            if (settings.use_filter_ngram() || settings.use_filter_edge_ngram()) {
                error = "cannot set use_filter_superlemmer with use_filter_ngram or use_filter_edge_ngram at the same time";
                return false;
            }

            if (!settings.has_language()) {
                error = "language required when use_filter_superlemmer is set";
                return false;
            }

            for (const auto& language : languages) {
                if (!IsSuperLemmerSupportedLanguage(language)) {
                    error = "language is not supported by superlemmer";
                    return false;
                }
            }
        }

        if (settings.has_language() && !settings.use_filter_snowball() && !settings.use_filter_superlemmer()) {
            // Currently, language is only used for stemming (use_filter_snowball).
            // In the future, it may be used for other language-sensitive operations (e.g., stopword filtering).
            error = "language setting is only supported with use_filter_snowball or use_filter_superlemmer at present; other uses may be supported in the future";
            return false;
        }

        if (settings.use_filter_stopwords()) {
            auto stopWordsLanguages = languages;
            if (stopWordsLanguages.size() == 0) {
                stopWordsLanguages.push_back("english");
            }

            for (const auto& language : stopWordsLanguages) {
                if (!GetStopwords(language)) {
                    error = "language is not supported by stopword filter";
                    return false;
                }
            }
        }

        if (settings.use_filter_ngram() || settings.use_filter_edge_ngram()) {
            if (settings.use_filter_ngram() && settings.use_filter_edge_ngram()) {
                error = "only one of use_filter_ngram or use_filter_edge_ngram should be set, not both";
                return false;
            }
            if (!settings.has_filter_ngram_min_length()) {
                error = "filter_ngram_min_length should be set with use_filter_ngram/use_filter_edge_ngram";
                return false;
            }
            if (!settings.has_filter_ngram_max_length()) {
                error = "filter_ngram_max_length should be set with use_filter_ngram/use_filter_edge_ngram";
                return false;
            }
            if (!ValidateSettingInRange("filter_ngram_min_length", settings.filter_ngram_min_length(), 1, 20, error)) {
                return false;
            }
            if (!ValidateSettingInRange("filter_ngram_max_length", settings.filter_ngram_max_length(), 1, 20, error)) {
                return false;
            }
            if (settings.filter_ngram_min_length() > settings.filter_ngram_max_length()) {
                error = "Invalid filter_ngram_min_length: should be less than or equal to filter_ngram_max_length";
                return false;
            }
        } else {
            if (settings.has_filter_ngram_min_length()) {
                error = "use_filter_ngram or use_filter_edge_ngram should be set with filter_ngram_min_length";
                return false;
            }
            if (settings.has_filter_ngram_max_length()) {
                error = "use_filter_ngram or use_filter_edge_ngram should be set with filter_ngram_max_length";
                return false;
            }
        }

        if (settings.use_filter_length()) {
            if (!settings.has_filter_length_min() && !settings.has_filter_length_max()) {
                error = "either filter_length_min or filter_length_max should be set with use_filter_length";
                return false;
            }
            if (settings.has_filter_length_min() && !ValidateSettingInRange("filter_length_min", settings.filter_length_min(), 1, 1000, error)) {
                return false;
            }
            if (settings.has_filter_length_max() && !ValidateSettingInRange("filter_length_max", settings.filter_length_max(), 1, 1000, error)) {
                return false;
            }
            if (settings.has_filter_length_min() && settings.has_filter_length_max() && settings.filter_length_min() > settings.filter_length_max()) {
                error = "Invalid filter_length_min: should be less than or equal to filter_length_max";
                return false;
            }
        } else {
            if (settings.has_filter_length_min()) {
                error = "use_filter_length should be set with filter_length_min";
                return false;
            }
            if (settings.has_filter_length_max()) {
                error = "use_filter_length should be set with filter_length_max";
                return false;
            }
        }

        return true;
    }
}

void BuildNgrams(const TString& token, size_t lengthMin, size_t lengthMax, bool edge, TVector<TString>& ngrams) {
    const unsigned char* ngram_begin_ptr = (const unsigned char*)token.data();
    const unsigned char* end = ngram_begin_ptr + token.size();
    wchar32 symbol;
    size_t symbolBytes;

    while (ngram_begin_ptr < end) {
        const unsigned char* ngram_end_ptr = ngram_begin_ptr;
        size_t ngram_length = 0;
        while (ngram_end_ptr < end) {
            if (SafeReadUTF8Char(symbol, symbolBytes, ngram_end_ptr, end) != RECODE_OK) {
                Y_ASSERT(false); // should already be validated during tokenization
                return;
            }
            ngram_length++;
            ngram_end_ptr += symbolBytes;
            if (lengthMin <= ngram_length && ngram_length <= lengthMax) {
                ngrams.emplace_back((const char*)ngram_begin_ptr, ngram_end_ptr - ngram_begin_ptr);
            }
        }
        if (edge) {
            break; // only prefixes
        }
        if (SafeReadUTF8Char(symbol, symbolBytes, ngram_begin_ptr, end) != RECODE_OK) {
            Y_ASSERT(false); // should already be validated during tokenization
            return;
        }
        ngram_begin_ptr += symbolBytes;
    }
}

Ydb::Table::FulltextIndexSettings::Analyzers GetAnalyzersForQuery(Ydb::Table::FulltextIndexSettings::Analyzers analyzers) {
    // Prevent splitting tokens into ngrams
    analyzers.set_use_filter_ngram(false);
    analyzers.set_use_filter_edge_ngram(false);
    // Prevent dropping patterns by length
    analyzers.set_use_filter_length(false);

    return analyzers;
}

TVector<TString> Analyze(const TStringBuf text, const Ydb::Table::FulltextIndexSettings::Analyzers& settings, const std::unordered_set<wchar32>& ignoredDelimiters) {
    TVector<TString> tokens = Tokenize(text, settings.tokenizer(), ignoredDelimiters);
    const auto languages = ParseLanguages(settings.language());

    if (settings.use_filter_lowercase()) {
        for (auto i : xrange(tokens.size())) {
            tokens[i] = ToLowerUTF8(tokens[i]);
        }
    }

    if (settings.use_filter_stopwords()) {
        auto stopWordsLanguages = languages;
        if (stopWordsLanguages.size() == 0) {
            stopWordsLanguages.push_back("english");
        }
        tokens.erase(std::remove_if(tokens.begin(), tokens.end(), [&](const TString& token) {
            const TString lowerToken = ToLowerUTF8(token);
            for (const auto& language : stopWordsLanguages) {
                const THashSet<TStringBuf>* stopwords = GetStopwords(language);
                Y_ENSURE(stopwords);
                if (stopwords->contains(lowerToken)) {
                    return true;
                }
            }
            return false;
        }), tokens.end());
    }

    if (settings.use_filter_length() && (settings.has_filter_length_min() || settings.has_filter_length_max())) {
        tokens.erase(std::remove_if(tokens.begin(), tokens.end(), [&](const TString& token){
            auto length = GetLengthUTF8(token);
            if (settings.has_filter_length_min() && length < static_cast<size_t>(settings.filter_length_min())) {
                return true;
            }
            if (settings.has_filter_length_max() && length > static_cast<size_t>(settings.filter_length_max())) {
                return true;
            }
            return false;
        }), tokens.end());
    }

    if (settings.use_filter_snowball()) {
        Y_ENSURE(settings.has_language());
        if (languages.size() == 1) {
            auto& stemmer = GetSnowballStemmer(languages.front());
            for (auto& token : tokens) {
                ApplySnowball(*stemmer.Stemmer, token);
            }
        } else {
            TVector<TSnowballStemmer*> selectedStemmers;
            selectedStemmers.reserve(languages.size());
            for (const auto& language : languages) {
                selectedStemmers.push_back(&GetSnowballStemmer(language));
            }

            for (auto& token : tokens) {
                const auto script = DetectWordScript(token);
                if (!script) {
                    continue;
                }
                const auto stemmer = std::find_if(selectedStemmers.begin(), selectedStemmers.end(), [&](const auto& item) {
                    return item->Scripts & ScriptBit(*script);
                });
                if (stemmer != selectedStemmers.end()) {
                    ApplySnowball(*(*stemmer)->Stemmer, token);
                }
            }
        }
    }

    if (settings.use_filter_superlemmer()) {
        for (auto& token : tokens) {
            ApplySuperLemmerInplace(settings.language(), token);
        }
    }

    if (settings.use_filter_ngram() || settings.use_filter_edge_ngram()) {
        TVector<TString> ngrams;
        for (const auto& token : tokens) {
            BuildNgrams(token, settings.filter_ngram_min_length(), settings.filter_ngram_max_length(), settings.use_filter_edge_ngram(), ngrams);
        }
        tokens.swap(ngrams);
    }

    return tokens;
}

TVector<TString> BuildSearchTerms(const TString& query, const Ydb::Table::FulltextIndexSettings::Analyzers& settings) {
    const bool expectWildcard = settings.use_filter_ngram() || settings.use_filter_edge_ngram();
    const bool edge = settings.use_filter_edge_ngram();

    if (!expectWildcard) {
        return Analyze(query, settings);
    }

    const Ydb::Table::FulltextIndexSettings::Analyzers analyzersForQuery = GetAnalyzersForQuery(settings);

    TVector<TString> searchTerms;
    for (const TString& pattern : Analyze(query, analyzersForQuery, std::unordered_set<wchar32>{'%', '_'})) {
        for (const auto& term : StringSplitter(pattern).SplitBySet("%_")) {
            const TString token(term.Token());
            const i64 tokenLength = GetLengthUTF8(token);

            if (tokenLength != 0 && analyzersForQuery.filter_ngram_min_length() <= tokenLength) {
                const size_t upper = std::min(static_cast<i64>(analyzersForQuery.filter_ngram_max_length()), tokenLength);
                BuildNgrams(token, upper, upper, edge, searchTerms);
            }

            if (edge) {
                break;
            }
        }
    }
    return searchTerms;
}

TVector<TString> BuildStringMatchTerms(TStringBuf text, TStringBuf mode, std::optional<char> escape,
    const Ydb::Table::FulltextIndexSettings::Analyzers& settings)
{
    if (mode == "ILIKE" && !settings.use_filter_lowercase()) {
        return {};
    }
    const bool like = mode == "LIKE" || mode == "ILIKE";
    const bool startsWithAny = mode == "ENDS_WITH" || mode == "CONTAINS";
    const bool endsWithAny = mode == "STARTS_WITH" || mode == "CONTAINS";
    Y_ENSURE(like || mode == "EXACT" || startsWithAny || endsWithAny, "Unknown string match mode: " << mode);
    std::optional<TString> foldSafePattern;
    // Preserve legacy Re2::PatternFromLike's ignored escapes and NUL quoting.
    if (like && escape) {
        if (*escape == '\0' || *escape == '%' || *escape == '_' || *escape == '\\') {
            escape.reset();
        } else if ((*escape == 'x' || *escape == '0') && text.find('\0') != TStringBuf::npos) {
            return {};
        } else {
            bool pairedEscapeBeforeBackslash = false;
            for (size_t slash = text.find('\\'); slash != TStringBuf::npos; slash = text.find('\\', slash + 1)) {
                size_t start = slash;
                while (start && text[start - 1] == *escape) {
                    --start;
                }
                if ((slash - start) % 2) {
                    // Legacy Re2::PatternFromLike keeps an active escape across a backslash.
                    return {};
                }
                pairedEscapeBeforeBackslash |= start != slash;
            }
            if (pairedEscapeBeforeBackslash && mode == "ILIKE") {
                // These patterns previously used the scan's Unicode case folding.
                foldSafePattern = MakeFoldSafeLikePattern(text, *escape);
                if (!foldSafePattern) {
                    return {};
                }
                text = *foldSafePattern;
            }
        }
    }
    const bool ngram = settings.use_filter_ngram() || settings.use_filter_edge_ngram();
    const bool edge = settings.use_filter_edge_ngram();
    const bool wholeTokens = !ngram || settings.use_filter_stopwords() || settings.use_filter_length();
    auto analyzers = GetAnalyzersForQuery(settings);
    if (wholeTokens) {
        analyzers.set_use_filter_length(settings.use_filter_length());
    }
    TVector<TString> searchTerms;
    TString literal;
    bool followsWildcard = startsWithAny;

    auto appendAnalyzed = [&](TStringBuf text) {
        for (const auto& token : Analyze(text, analyzers)) {
            if (!ngram) {
                searchTerms.push_back(token);
                continue;
            }
            const i64 length = GetLengthUTF8(token);
            if (length >= analyzers.filter_ngram_min_length()) {
                const size_t upper = std::min(static_cast<i64>(analyzers.filter_ngram_max_length()), length);
                BuildNgrams(token, upper, upper, edge, searchTerms);
            }
        }
    };

    auto appendLiteral = [&](bool precedesWildcard) {
        const bool trimStart = followsWildcard && (edge || wholeTokens ||
            (analyzers.tokenizer() == Ydb::Table::FulltextIndexSettings::STANDARD && HasUncertainHebrewPrefix(literal)));
        const bool trimEnd = precedesWildcard && wholeTokens;
        if (trimStart || trimEnd) {
            // Prefix grams and whole-token indexes require known token boundaries.
            const auto* ptr = reinterpret_cast<const unsigned char*>(literal.data());
            const auto* end = ptr + literal.size();
            size_t start = trimStart ? literal.size() : 0;
            size_t finish = trimEnd ? 0 : literal.size();
            wchar32 previous = 0x200D; // An unknown prefix may end in a ZWJ.
            TVector<TString> separatorTokens;
            while (ptr < end) {
                wchar32 symbol;
                size_t bytes = 0;
                if (SafeReadUTF8Char(symbol, bytes, ptr, end) != RECODE_OK) {
                    literal.clear();
                    return;
                }
                bool delimiter = analyzers.tokenizer() == Ydb::Table::FulltextIndexSettings::ALPHANUMERIC
                    ? IsNonStandard(symbol)
                    : analyzers.tokenizer() != Ydb::Table::FulltextIndexSettings::KEYWORD && IsWhitespace(symbol) &&
                        (analyzers.tokenizer() != Ydb::Table::FulltextIndexSettings::STANDARD || !IsKatakanaOrSymbol(symbol));
                if (!delimiter && analyzers.tokenizer() == Ydb::Table::FulltextIndexSettings::STANDARD &&
                    previous != 0x200D && IsNonStandard(symbol) &&
                    !IsExtendNumLet(symbol) && !IsExtendOrFormat(symbol) &&
                    !IsMidLetterChar(symbol) && !IsMidNumberChar(symbol) && symbol != '\"' && symbol != '\'')
                {
                    // Reuse the tokenizer to distinguish punctuation from script-specific tokens.
                    separatorTokens.clear();
                    TokenizeStandard(TStringBuf(reinterpret_cast<const char*>(ptr), bytes), separatorTokens, {});
                    delimiter = separatorTokens.empty();
                }
                if (delimiter) {
                    const size_t offset = ptr - reinterpret_cast<const unsigned char*>(literal.data());
                    if (trimStart && start == literal.size()) {
                        start = offset + bytes;
                    }
                    if (trimEnd) {
                        finish = offset;
                    }
                }
                ptr += bytes;
                previous = symbol;
            }
            literal = start <= finish ? literal.substr(start, finish - start) : TString();
        }
        if (ngram && !edge && followsWildcard && !trimStart &&
            analyzers.tokenizer() == Ydb::Table::FulltextIndexSettings::STANDARD)
        {
            // An unknown prefix ending in ZWJ can absorb one leading symbol or
            // script character. Further literal ZWJs can continue that context.
            const auto* begin = reinterpret_cast<const unsigned char*>(literal.data());
            const auto* ptr = begin;
            const auto* end = begin + literal.size();
            bool mayBeJoined = true;
            while (ptr < end) {
                wchar32 symbol;
                size_t bytes = 0;
                if (SafeReadUTF8Char(symbol, bytes, ptr, end) != RECODE_OK) {
                    literal.clear();
                    return;
                }
                if (IsExtendNumLet(symbol) || IsExtendOrFormat(symbol)) {
                    mayBeJoined = symbol == 0x200D;
                    ptr += bytes;
                    continue;
                }
                if (IsALetter(symbol) || IsDecdigit(symbol) || IsWhitespace(symbol) || !mayBeJoined) {
                    break;
                }
                ptr += bytes;
                mayBeJoined = false;
            }
            const size_t trim = ptr - begin;
            if (trim) {
                // Preserve original token boundaries: trimming then tokenizing
                // "カ_タabc" would incorrectly join "_タabc" into one token.
                const auto tokens = Tokenize(literal, analyzers.tokenizer(), {});
                size_t offset = 0;
                for (const auto& token : tokens) {
                    const size_t start = literal.find(token, offset);
                    Y_ASSERT(start != TString::npos);
                    offset = start + token.size();
                    if (offset > trim) {
                        appendAnalyzed(TStringBuf(token).SubStr(trim > start ? trim - start : 0));
                    }
                }
                literal.clear();
                return;
            }
        }
        if (literal.empty() && (followsWildcard || precedesWildcard)) {
            return;
        }
        appendAnalyzed(literal);
        literal.clear();
    };

    if (!like) {
        literal = TString(text);
        appendLiteral(endsWithAny);
    } else {
        for (size_t i = 0; i < text.size(); ++i) {
            const char c = text[i];
            if (escape && c == *escape) {
                if (i + 1 < text.size()) {
                    literal.push_back(text[++i]);
                }
            } else if (c == '%' || c == '_') {
                appendLiteral(true);
                followsWildcard = true;
            } else {
                literal.push_back(c);
            }
        }
        appendLiteral(false);
    }
    return searchTerms;
}

namespace {
    // True if the query uses the `+term` required-term syntax: a `+` that begins
    // the query or follows ASCII whitespace (i.e. starts a term). A `+` inside a
    // term (e.g. "c++") is not an operator and does not trigger the per-term path.
    bool HasRequiredOperator(const TString& query) {
        bool atTermStart = true;
        for (const char c : query) {
            const bool ws = (c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v');
            if (ws) {
                atTermStart = true;
                continue;
            }
            if (c == '+' && atTermStart) {
                return true;
            }
            atTermStart = false;
        }
        return false;
    }
}

TVector<TSearchTerm> BuildSearchTermsStructured(const TString& query, const Ydb::Table::FulltextIndexSettings::Analyzers& settings) {
    // Fast path: no `+term` syntax -> tokenize exactly like BuildSearchTerms over
    // the whole query, every term optional. Keeps full backward compatibility
    // (e.g. keyword-tokenizer queries stay a single token).
    if (!HasRequiredOperator(query)) {
        TVector<TSearchTerm> result;
        for (auto& token : BuildSearchTerms(query, settings)) {
            result.push_back({std::move(token), /* required */ false});
        }
        return result;
    }

    // Query-parser layer: split into whitespace-delimited raw terms, strip a single
    // leading `+` (required), then run the analyzer over each term body and tag every
    // resulting token with the term's required flag.
    TVector<TSearchTerm> result;
    for (const auto& part : StringSplitter(query).SplitBySet(" \t\n\r\f\v").SkipEmpty()) {
        TStringBuf raw = part.Token();
        bool required = false;
        if (raw.StartsWith('+')) {
            required = true;
            raw.Skip(1);
        }
        if (raw.empty()) {
            continue; // bare `+`
        }
        for (auto& token : BuildSearchTerms(TString(raw), settings)) {
            result.push_back({std::move(token), required});
        }
    }
    return result;
}

bool ValidateColumnsMatches(const NProtoBuf::RepeatedPtrField<TString>& columns, const Ydb::Table::FulltextIndexSettings& settings, TString& error) {
    return ValidateColumnsMatches(TVector<TString>{columns.begin(), columns.end()}, settings, error);
}

bool ValidateColumnsMatches(const TVector<TString>& columns, const Ydb::Table::FulltextIndexSettings& settings, TString& error) {
    TVector<TString> settingsColumns(::Reserve(settings.columns().size()));
    for (auto column : settings.columns()) {
        settingsColumns.push_back(column.column());
    }

    // The indexed (text) columns must be the suffix of the index key columns;
    // any leading key columns are prefix columns.
    if (settingsColumns.size() > columns.size() ||
        !std::equal(settingsColumns.begin(), settingsColumns.end(), columns.end() - settingsColumns.size()))
    {
        error = TStringBuilder() << "indexed columns " << settingsColumns << " should be the suffix of index columns " << columns;
        return false;
    }

    error = "";
    return true;
}

bool ValidateSettings(const Ydb::Table::FulltextIndexSettings& settings, TString& error) {
    // layout is set automatically based on index type (fulltext_plain vs fulltext_relevance)

    if (settings.columns().empty()) {
        error = "columns should be set";
        return false;
    }

    // current implementation limitation:
    if (settings.columns().size() != 1) {
        error = "columns should have a single value";
        return false;
    }

    for (auto column : settings.columns()) {
        if (!column.has_column()) {
            error = "column name should be set";
            return false;
        }

        // current implementation limitation:
        if (!settings.columns().at(0).has_analyzers()) {
            error = "column analyzers should be set";
            return false;
        }
        if (!ValidateSettings(column.analyzers(), error)) {
            return false;
        }
    }

    error = "";
    return true;
}

bool HasSuperLemmer(const Ydb::Table::FulltextIndexSettings& settings) {
    for (const auto& column : settings.columns()) {
        if (column.has_analyzers() && column.analyzers().use_filter_superlemmer()) {
            return true;
        }
    }
    return false;
}

bool FillSetting(Ydb::Table::FulltextIndexSettings& settings, const TString& nameLower, const TString& value, TString& error) {
    error = "";

    Ydb::Table::FulltextIndexSettings::Analyzers* analyzers = settings.columns().empty()
        ? settings.add_columns()->mutable_analyzers()
        : settings.mutable_columns()->rbegin()->mutable_analyzers();

    if (nameLower == "analyzer") {
        return ApplyAnalyzer(value, *analyzers, error);
    } else if (nameLower == "tokenizer") {
        analyzers->set_tokenizer(ParseTokenizer(value, error));
    } else if (nameLower == "language") {
        analyzers->set_language(value);
    } else if (nameLower == "use_filter_lowercase") {
        analyzers->set_use_filter_lowercase(ParseBool(nameLower, value, error));
    } else if (nameLower == "use_filter_stopwords") {
        analyzers->set_use_filter_stopwords(ParseBool(nameLower, value, error));
    } else if (nameLower == "use_filter_ngram") {
        analyzers->set_use_filter_ngram(ParseBool(nameLower, value, error));
    } else if (nameLower == "use_filter_edge_ngram") {
        analyzers->set_use_filter_edge_ngram(ParseBool(nameLower, value, error));
    } else if (nameLower == "filter_ngram_min_length") {
        analyzers->set_filter_ngram_min_length(ParseInt32(nameLower, value, error));
    } else if (nameLower == "filter_ngram_max_length") {
        analyzers->set_filter_ngram_max_length(ParseInt32(nameLower, value, error));
    } else if (nameLower == "use_filter_length") {
        analyzers->set_use_filter_length(ParseBool(nameLower, value, error));
    } else if (nameLower == "filter_length_min") {
        analyzers->set_filter_length_min(ParseInt32(nameLower, value, error));
    } else if (nameLower == "filter_length_max") {
        analyzers->set_filter_length_max(ParseInt32(nameLower, value, error));
    } else if (nameLower == "use_filter_snowball") {
        analyzers->set_use_filter_snowball(ParseBool(nameLower, value, error));
    } else if (nameLower == "use_filter_superlemmer") {
        analyzers->set_use_filter_superlemmer(ParseBool(nameLower, value, error));
    } else {
        error = TStringBuilder() << "Unknown index setting: " << nameLower;
        return false;
    }

    return !error;
}

void AddVarint(TVector<ui8>& buf, ui64 num) {
    while (true) {
        if (num < 0x80) {
            buf.push_back((ui8)num);
            break;
        } else {
            buf.push_back(0x80 | (ui8)(num & 0x7F));
            num >>= 7;
        }
    }
}

// regular varint but with an additional flag in the second most-significant bit
void AddVarintWithFlag(TVector<ui8>& buf, ui64 num, bool flag) {
    if (num < 0x40) {
        buf.push_back(((ui8)num | (flag ? 0x40 : 0)));
        return;
    } else {
        buf.push_back(0x80 | (flag ? 0x40 : 0) | (ui8)(num & 0x3F));
        num >>= 6;
        AddVarint(buf, num);
    }
}

ui64 ReadVarint(TConstArrayRef<ui8> buf, size_t& pos) {
    ui64 r = 0;
    ui32 o = 0;
    bool terminated = false;
    while (pos < buf.size()) {
        ui64 c = buf[pos++];
        const ui64 payload = c & 0x7F;
        Y_ENSURE(payload <= (Max<ui64>() >> o), "Fulltext delta contains an overflowing varint");
        r |= (payload << o);
        if (!(c & 0x80)) {
            Y_ENSURE(o == 0 || payload != 0, "Fulltext delta contains a non-canonical varint");
            terminated = true;
            break;
        }
        o += 7;
        Y_ENSURE(o < 64);
    }
    Y_ENSURE(terminated, "Fulltext delta contains a truncated varint");
    return r;
}

ui64 ReadVarintWithFlag(TConstArrayRef<ui8> buf, size_t& pos, bool& flag) {
    flag = false;
    if (pos >= buf.size()) {
        return 0;
    }
    ui8 c = buf[pos++];
    flag = !!(c & 0x40);
    ui64 r = c & 0x3F;
    if (c & 0x80) {
        const ui64 tail = ReadVarint(buf, pos);
        Y_ENSURE(tail <= (Max<ui64>() >> 6), "Fulltext delta contains an overflowing flagged varint");
        r |= tail << 6;
    }
    return r;
}

TDeltaReader::TDeltaReader(TConstArrayRef<ui8> buf, bool withFreq, bool sign) {
    Buf = buf;
    Pos = 0;
    LastId = 0;
    WithFreq = withFreq;
    Sign = sign;
    MaxId = (sign ? INT64_MAX : UINT64_MAX);
}

bool TDeltaReader::Read(ui64& docId, ui32& freq) {
    if (Pos >= Buf.size()) {
        return false;
    }
    ui64 prevPos = Pos;
    bool hasFreq = false;
    const ui64 delta = WithFreq
        ? ReadVarintWithFlag(Buf, Pos, hasFreq)
        : ReadVarint(Buf, Pos);
    if (!prevPos && Sign) {
        // Decode first item as zigzag. Every ui64 representation maps to one valid i64 value.
        docId = (delta >> 1) ^ -(delta & 1);
    } else if (Sign) {
        // Signed postings are ordered as i64, while their positive delta intentionally uses modular
        // ui64 arithmetic when crossing -1 -> 0.
        docId = LastId + delta;
        Y_ENSURE(static_cast<i64>(docId) > static_cast<i64>(LastId),
            "Fulltext delta contains an overflowing signed document id");
    } else {
        Y_ENSURE(delta <= Max<ui64>() - LastId, "Fulltext delta contains an overflowing document id");
        docId = LastId + delta;
    }
    const ui64 decodedFreq = hasFreq ? ReadVarint(Buf, Pos) : 1;
    Y_ENSURE(decodedFreq <= Max<ui32>(), "Fulltext delta contains an overflowing frequency");
    Y_ENSURE(!hasFreq || decodedFreq > 1, "Fulltext delta contains a non-canonical frequency");
    freq = static_cast<ui32>(decodedFreq);
    if (Sign ? ((i64)docId > (i64)MaxId) : (docId > MaxId)) {
        Pos = prevPos;
        return false;
    }
    LastId = docId;
    return true;
}

void TDeltaReader::Save() {
    SavedPos = Pos;
    SavedLastId = LastId;
}

void TDeltaReader::Restore() {
    Pos = SavedPos;
    LastId = SavedLastId;
}

void TDeltaReader::SetMaxId(ui64 maxId) {
    MaxId = maxId;
}

void TDeltaWriter::Reset(bool withFreq, bool sign) {
    Buf.clear();
    MaxId = 0;
    Count = 0;
    WithFreq = withFreq;
    Sign = sign;
}

void TDeltaWriter::Add(ui64 DocId, ui32 Freq) {
    ui64 diff = DocId - MaxId;
    Y_ENSURE(!Count || (Sign ? ((i64)DocId > (i64)MaxId) : (DocId > MaxId)));
    if (!Count && Sign) {
        // Encode first item as zigzag, same as in protobuf
        i64 sdiff = (i64)diff;
        diff = (sdiff << 1) ^ (sdiff >> 63);
    }
    if (WithFreq) {
        AddVarintWithFlag(Buf, diff, Freq > 1);
        if (Freq > 1) {
            AddVarint(Buf, Freq);
        }
    } else {
        AddVarint(Buf, diff);
    }
    MaxId = DocId;
    Count++;
}

ui64 TDeltaWriter::GetMaxId() const {
    return MaxId;
}

ui64 TDeltaWriter::GetCount() const {
    return Count;
}

TConstArrayRef<ui8> TDeltaWriter::GetBuf() const {
    return Buf;
}

void TMultiDeltaReader::Reset(bool withFreq, bool sign) {
    Readers.clear();
    OwnedReaders.clear();
    Items.clear();
    WithFreq = withFreq;
    Sign = sign;
    OneLeft = false;
    Started = false;
    NextItem = {};
}

void TMultiDeltaReader::Add(bool added, TDeltaReader* rdr) {
    Y_ENSURE(!Started);
    Readers.push_back({ rdr, added, false });
}

void TMultiDeltaReader::Add(bool added, TConstArrayRef<ui8> buf) {
    Y_ENSURE(!Started);
    if (!buf.size()) {
        return;
    }
    auto rdr = std::make_unique<TDeltaReader>(buf, WithFreq, Sign);
    Readers.push_back({ rdr.get(), added, true });
    OwnedReaders.push_back(std::move(rdr));
}

void TMultiDeltaReader::Pop() {
    if (!Readers.size()) {
        return;
    }
    auto& last = Readers.back();
    for (auto& item: Items) {
        Y_ENSURE(item.RdrId != Readers.size());
    }
    if (last.Owned) {
        Y_ENSURE(OwnedReaders.size() > 0 && OwnedReaders.back().get() == last.Reader);
        OwnedReaders.pop_back();
    }
    Readers.pop_back();
}

void TMultiDeltaReader::SetMaxId(ui64 maxId) {
    Y_ENSURE(!Items.size());
    for (auto& rdr: Readers) {
        rdr.Reader->SetMaxId(maxId);
    }
}

void TMultiDeltaReader::Start() {
    Y_ENSURE(!Started);
    Started = true;
    if (Readers.size() == 1 && Readers[0].Added) {
        // Single deleted segment should never happen, don't use OneLeft with it
        OneLeft = true;
    } else {
        for (size_t i = 0; i < Readers.size(); i++) {
            Consume(i + 1, Readers[i]);
        }
        if (Items.size() > 0) {
            SelectNext();
        }
    }
}

void TMultiDeltaReader::Stop() {
    Y_ENSURE(!Items.size()); // restart is allowed, for example after changing MaxId
    OneLeft = false;
    Started = false;
}

void TMultiDeltaReader::SelectNext() {
    std::pop_heap(Items.begin(), Items.end(), Sign ? CompareSigned : CompareItems);
    NextItem = Items.back();
    Items.pop_back();
    auto& rdr = Readers[NextItem.RdrId - 1];
    Consume(NextItem.RdrId, rdr);
}

void TMultiDeltaReader::Consume(ui32 rdrId, TReaderRef& rdr) {
    ui64 docId = 0;
    ui32 freq = 1;
    if (rdr.Reader->Read(docId, freq)) {
        const i64 signedFreq = static_cast<i64>(freq);
        Items.push_back(TItem{docId, rdr.Added ? signedFreq : -signedFreq, rdrId});
        std::push_heap(Items.begin(), Items.end(), Sign ? CompareSigned : CompareItems);
    }
}

bool TMultiDeltaReader::Read(ui64& docId, i64& freq) {
    Y_ENSURE(Started);
    if (OneLeft) {
        ui32 ufreq = 0;
        bool ok = Readers[0].Reader->Read(docId, ufreq);
        freq = ufreq;
        return ok;
    }
    TItem cur = NextItem;
    while (Items.size() > 0) {
        SelectNext();
        if (cur.DocId == NextItem.DocId) {
            // Add frequencies
            cur.Freq += NextItem.Freq;
        } else {
            if (cur.Freq != 0) {
                // Finished, item has non-zero frequency (not self-canceled by updates)
                // Leave NextItem as is
                docId = cur.DocId;
                freq = cur.Freq;
                return true;
            } else {
                // Scan the next item
                cur = NextItem;
            }
        }
    }
    NextItem = {};
    if (cur.Freq != 0) {
        // Finished, item has non-zero frequency (not self-canceled by updates)
        docId = cur.DocId;
        freq = cur.Freq;
        return true;
    }
    return false;
}

bool TMultiDeltaReader::ReadPositive(ui64& docId, ui32& ufreq) {
    bool ok;
    i64 freq = 0;
    while (ok = Read(docId, freq)) {
        if (freq > 0) {
            Y_ENSURE(freq <= Max<ui32>(), "Merged fulltext frequency exceeds ui32");
            ufreq = (ui32)freq;
            return true;
        }
    }
    return false;
}

}

template<> inline
void Out<TVector<TString>>(IOutputStream& o, const TVector<TString> &vec) {
    o << "[ ";
    for (const auto &x : vec)
        o << x << ' ';
    o << "]";
}
