#include "fulltext_regex.h"
#include "fulltext_query.h"

#include <re2/re2.h>
#include <re2/regexp.h>
#include <util/charset/utf8.h>
#include <util/generic/algorithm.h>
#include <util/string/ascii.h>

#include <algorithm>
#include <iterator>

namespace NKikimr::NFulltext {
namespace {

using EOp = TRegexCandidates::EOp;

// Retain short finite alternatives until their surrounding literals are known.
// RE2 parses "cat|car" as "ca[rt]", whose two parts alone have no trigram.
struct TFragment {
    TVector<TString> Literals;
    TRegexCandidates Filter;
    // A non-finite fragment can still start and end with known literal alternatives.
    TVector<TString> Prefix;
    TVector<TString> Suffix;
};

struct TExtractor {
    const Ydb::Table::FulltextIndexSettings::Analyzers& Settings;
    bool Utf8;
    static constexpr size_t MaxAlternatives = 16;
    static constexpr size_t MaxTerms = 256;
    size_t RemainingNodes = 256;
    size_t RemainingTerms = MaxTerms;
    size_t RemainingRepeatBytes = 1024;
    size_t TermsPerLiteral = MaxTerms;
    TVector<size_t> TermCounts;
    bool MinimalCover = false;
    bool SawAlternatives = false;
    bool ExpandAlternatives = false;

    static size_t TermCount(const TRegexCandidates& expr) {
        size_t count = 0;
        expr.ForEachTerm([&](const TString&) { ++count; });
        return count;
    }

    static void RemoveRedundantAlternatives(TVector<TRegexCandidates>& branches) {
        for (auto branch = branches.begin(); branch != branches.end();) {
            // Only top-level terms of a conjunction are known to be present.
            auto required = [&](const TString& term) {
                return branch->Op == EOp::Term ? branch->Term == term : AnyOf(branch->Children, [&](const auto& child) {
                    return child.Op == EOp::Term && child.Term == term;
                });
            };
            if (AnyOf(branches, [&](const auto& other) { return &other != &*branch && other.Matches(required); })) {
                branch = branches.erase(branch);
            } else {
                ++branch;
            }
        }
    }

    TRegexCandidates Combine(EOp op, TVector<TRegexCandidates> children) const {
        TRegexCandidates result{.Op = op};
        for (auto& child : children) {
            if (child.Op == EOp::Any) {
                if (op == EOp::Or) {
                    return {};
                }
            } else if (child.Op == op) {
                result.Children.insert(result.Children.end(), std::make_move_iterator(child.Children.begin()),
                    std::make_move_iterator(child.Children.end()));
            } else {
                result.Children.push_back(std::move(child));
            }
        }
        if (result.Children.empty()) {
            return {};
        }
        if (op == EOp::Or && result.Children.size() > 1 && result.Children.size() <= MaxAlternatives) {
            RemoveRedundantAlternatives(result.Children);
        }
        if (result.Children.size() == 1) {
            return std::move(result.Children.front());
        }
        if (MinimalCover) {
            // Every OR branch needs a posting. For an AND, any constrained child suffices.
            if (op == EOp::And) {
                return std::move(*std::ranges::min_element(result.Children, {}, TermCount));
            }
            if (TermCount(result) > MaxTerms) {
                return {};
            }
        }
        return result;
    }

    size_t FairTermLimit() {
        if (RemainingTerms != 0) {
            return MaxTerms;
        }
        // Fully fund short literals first, then share the rest among the longer ones.
        Sort(TermCounts);
        size_t remaining = MaxTerms;
        for (size_t i = 0; i < TermCounts.size(); ++i) {
            const size_t share = remaining / (TermCounts.size() - i);
            if (TermCounts[i] > share) {
                return std::max<size_t>(1, share);
            }
            remaining -= TermCounts[i];
        }
        return MaxTerms;
    }

    TRegexCandidates FilterLiterals(const TVector<TString>& literals) {
        TVector<TRegexCandidates> alternatives;
        for (const auto& literal : literals) {
            auto grams = BuildStringMatchTerms(literal, "REGEX_LITERAL", {}, Settings);
            SortUnique(grams);
            if (grams.empty()) {
                return {}; // Every alternative must constrain the index read.
            }
            if (MinimalCover) {
                grams.crop(1);
            } else {
                TermCounts.push_back(grams.size());
                grams.crop(std::min(RemainingTerms, TermsPerLiteral));
                RemainingTerms -= grams.size();
            }
            TVector<TRegexCandidates> terms;
            for (auto& gram : grams) {
                terms.push_back({.Op = EOp::Term, .Term = std::move(gram)});
            }
            alternatives.push_back(Combine(EOp::And, std::move(terms)));
        }
        return Combine(EOp::Or, std::move(alternatives));
    }

    TRegexCandidates Filter(TFragment fragment) {
        if (!fragment.Literals.empty()) {
            return FilterLiterals(fragment.Literals);
        }
        if (fragment.Prefix.empty() && fragment.Suffix.empty()) {
            return std::move(fragment.Filter);
        }
        TVector<TRegexCandidates> filters;
        filters.push_back(FilterLiterals(fragment.Prefix));
        if (fragment.Suffix != fragment.Prefix) {
            filters.push_back(FilterLiterals(fragment.Suffix));
        }
        filters.push_back(std::move(fragment.Filter));
        return Combine(EOp::And, std::move(filters));
    }

    static TVector<TString> Product(const TVector<TString>& left, const TVector<TString>& right) {
        TVector<TString> joined;
        joined.reserve(left.size() * right.size());
        for (const auto& prefix : left) {
            for (const auto& suffix : right) {
                joined.push_back(prefix + suffix);
            }
        }
        return joined;
    }

    TVector<TString> ExpandRepeat(const TVector<TString>& literals, int min, int max) {
        if (literals.empty() || max < min) {
            return {};
        }
        size_t literalBytes = 0;
        for (const auto& literal : literals) {
            literalBytes += literal.size();
        }
        size_t bytes = 0;
        size_t count = 0;
        size_t words = 1;
        for (int n = 0; n <= max; ++n) {
            if (words > MaxAlternatives) {
                return {};
            }
            if (n >= min) {
                count += words;
                // Each input literal occurs words / literals.size() times at each position.
                bytes += n * (words / literals.size()) * literalBytes;
                if (count > MaxAlternatives || bytes > RemainingRepeatBytes) {
                    return {};
                }
            }
            words *= literals.size();
        }
        RemainingRepeatBytes -= bytes;

        TVector<TString> result;
        result.reserve(count);
        if (literals.size() == 1) {
            for (int n = min; n <= max; ++n) {
                result.push_back(literals.front() * n);
            }
        } else {
            TVector<TString> copies = {TString{}};
            for (int n = 0; n <= max; ++n) {
                if (n >= min) {
                    result.insert(result.end(), copies.begin(), copies.end());
                }
                if (n < max) {
                    copies = Product(copies, literals);
                }
            }
        }
        return result;
    }

    bool AppendRune(TString& literal, re2::Rune rune) const {
        // In Latin-1 mode non-ASCII runes match individual bytes. Postings are UTF-8.
        if (!Utf8 && rune >= 128) {
            return false;
        }
        unsigned char data[4];
        size_t size;
        WriteUTF8Char(rune, size, data);
        literal.append(reinterpret_cast<const char*>(data), size);
        return true;
    }

    TFragment Concat(re2::Regexp* re, size_t depth) {
        TFragment result;
        TVector<TString> run;
        TVector<TRegexCandidates> filters;
        bool split = false;
        auto flush = [&] {
            if (!split) {
                // Keep the first and last runs open for a surrounding concatenation.
                result.Prefix = std::move(run);
                split = true;
            } else if (!run.empty()) {
                filters.push_back(FilterLiterals(run));
            }
            run.clear();
        };
        auto append = [&](TVector<TString>& literals) {
            if (literals.empty()) {
                return;
            }
            if (run.size() * literals.size() > MaxAlternatives) {
                flush(); // Each side is still independently required.
            }
            run = run.empty() ? std::move(literals) : Product(run, literals);
        };
        for (int i = 0; i < re->nsub(); ++i) {
            auto child = Extract(re->sub()[i], depth + 1);
            if (!child.Literals.empty()) {
                append(child.Literals);
            } else {
                append(child.Prefix);
                flush();
                filters.push_back(std::move(child.Filter));
                run = std::move(child.Suffix);
            }
        }
        if (!split) {
            return {.Literals = std::move(run)};
        }
        result.Suffix = std::move(run);
        result.Filter = Combine(EOp::And, std::move(filters));
        return result;
    }

    TFragment Extract(re2::Regexp* re, size_t depth) {
        if (depth >= 64 || !RemainingNodes) {
            return {};
        }
        --RemainingNodes;
        switch (re->op()) {
            case re2::kRegexpLiteral:
            case re2::kRegexpLiteralString: {
                // RE2 folds only ASCII letters in literal instructions. Unicode fold
                // alternatives such as S and ſ are represented by character classes.
                const bool skipFoldedLetters = (re->parse_flags() & re2::Regexp::FoldCase) && !Settings.use_filter_lowercase();
                TVector<TString> runs(1);
                const bool single = re->op() == re2::kRegexpLiteral;
                const int count = single ? 1 : re->nrunes();
                if (skipFoldedLetters && ExpandAlternatives) {
                    TVector<TString> spellings(1);
                    for (int i = 0; i < count; ++i) {
                        const auto rune = single ? re->rune() : re->runes()[i];
                        if (IsAsciiAlpha(rune)) {
                            if (spellings.size() * 2 > MaxAlternatives) {
                                break;
                            }
                            spellings = Product(spellings, {TString(1, AsciiToLower(rune)), TString(1, AsciiToUpper(rune))});
                        } else {
                            TString bytes;
                            if (!AppendRune(bytes, rune)) {
                                break;
                            }
                            for (auto& spelling : spellings) {
                                spelling += bytes;
                            }
                        }
                        if (i + 1 == count) {
                            return {.Literals = std::move(spellings)};
                        }
                    }
                }
                for (int i = 0; i < count; ++i) {
                    const auto rune = single ? re->rune() : re->runes()[i];
                    const bool folded = skipFoldedLetters && IsAsciiAlpha(rune);
                    SawAlternatives |= folded;
                    if (folded || !AppendRune(runs.back(), rune)) {
                        runs.emplace_back();
                    }
                }
                if (runs.size() == 1) {
                    return {.Literals = std::move(runs)};
                }
                // Runs separated by a folded letter or a raw Latin-1 byte are independent.
                TVector<TRegexCandidates> filters;
                for (size_t i = 1; i + 1 < runs.size(); ++i) {
                    if (!runs[i].empty()) {
                        filters.push_back(FilterLiterals({std::move(runs[i])}));
                    }
                }
                return {.Filter = Combine(EOp::And, std::move(filters)),
                    .Prefix = {std::move(runs.front())}, .Suffix = {std::move(runs.back())}};
            }
            case re2::kRegexpCharClass: {
                if (re->cc()->size() > static_cast<int>(MaxAlternatives)) {
                    return {};
                }
                TFragment result;
                for (auto range : *re->cc()) {
                    for (auto rune = range.lo; rune <= range.hi; ++rune) {
                        if (!AppendRune(result.Literals.emplace_back(), rune)) {
                            return {};
                        }
                    }
                }
                return result;
            }
            case re2::kRegexpEmptyMatch:
            case re2::kRegexpBeginLine:
            case re2::kRegexpEndLine:
            case re2::kRegexpBeginText:
            case re2::kRegexpEndText:
            case re2::kRegexpWordBoundary:
            case re2::kRegexpNoWordBoundary:
                // Assertions consume no text. The residual regex checks whether they hold.
                return {.Literals = {TString{}}};
            case re2::kRegexpConcat:
                return Concat(re, depth);
            case re2::kRegexpAlternate: {
                const size_t arms = re->nsub();
                if (arms > RemainingNodes) {
                    return {}; // We cannot visit even the root of every arm.
                }
                // Reserve the root and immediate children of each later arm. Share the
                // nodes equally if those alone would already exhaust the traversal budget.
                size_t reserved = arms;
                for (int i = 0; i < re->nsub(); ++i) {
                    reserved += re->sub()[i]->nsub();
                }
                const bool shareBudget = reserved > RemainingNodes;
                TVector<TFragment> alternatives;
                size_t count = 0;
                bool finite = true;
                for (int i = 0; i < re->nsub(); ++i) {
                    reserved -= 1 + re->sub()[i]->nsub();
                    const size_t later = shareBudget ? RemainingNodes - RemainingNodes / (arms - i) : reserved;
                    RemainingNodes -= later;
                    auto& child = alternatives.emplace_back(Extract(re->sub()[i], depth + 1));
                    RemainingNodes += later;
                    count += child.Literals.size();
                    finite &= !child.Literals.empty() && count <= MaxAlternatives;
                }
                TFragment result;
                TVector<TRegexCandidates> filters;
                for (auto& child : alternatives) {
                    if (finite) {
                        result.Literals.insert(result.Literals.end(), std::make_move_iterator(child.Literals.begin()),
                            std::make_move_iterator(child.Literals.end()));
                    } else {
                        filters.push_back(Filter(std::move(child)));
                    }
                }
                result.Filter = Combine(EOp::Or, std::move(filters));
                return result;
            }
            case re2::kRegexpCapture:
                return Extract(re->sub()[0], depth + 1);
            case re2::kRegexpQuest:
            case re2::kRegexpPlus:
            case re2::kRegexpRepeat: {
                const bool repeat = re->op() == re2::kRegexpRepeat;
                const bool optional = re->op() == re2::kRegexpQuest;
                const int max = repeat ? re->max() : (optional ? 1 : -1);
                const int min = repeat ? re->min() : (optional ? 0 : 1);
                if (max == 0) {
                    return {.Literals = {TString{}}};
                }
                if (min == 0 && max < 0) {
                    return {};
                }
                if (!ExpandAlternatives && min == 0 && max > 1) {
                    SawAlternatives = true;
                    return {};
                }
                auto child = Extract(re->sub()[0], depth + 1);
                if (min == 0 && max == 1) {
                    // Adding the empty alternative does not copy any literal bytes.
                    if (!child.Literals.empty() && child.Literals.size() < MaxAlternatives) {
                        child.Literals.emplace_back();
                        return child;
                    }
                    return {};
                }
                SawAlternatives |= min != max && (max > 0 || child.Literals.size() > 1);
                if (min == max || ExpandAlternatives) {
                    if (auto literals = ExpandRepeat(child.Literals, min, max); !literals.empty()) {
                        return {.Literals = std::move(literals)};
                    }
                }
                if (min == 0) {
                    return {};
                }
                if (min != max && (ExpandAlternatives || child.Literals.size() == 1)) {
                    // Extra copies can separate the two boundaries. Each end still contains min copies.
                    if (auto mandatory = ExpandRepeat(child.Literals, min, min); !mandatory.empty()) {
                        return {.Prefix = mandatory, .Suffix = std::move(mandatory)};
                    }
                }
                return {.Filter = Filter(std::move(child))};
            }
            default:
                return {};
        }
    }

    TRegexCandidates Run(re2::Regexp* re) {
        auto candidates = Filter(Extract(re, 0));
        const size_t limit = FairTermLimit();
        if (limit < MaxTerms) {
            // Retry only when the first pass could spend more than one literal's share.
            TExtractor fair{Settings, Utf8};
            fair.TermsPerLiteral = limit;
            fair.MinimalCover = TermCounts.size() > MaxTerms;
            fair.ExpandAlternatives = ExpandAlternatives;
            return fair.Filter(fair.Extract(re, 0));
        }
        return candidates;
    }
};

} // namespace

TRegexCandidates BuildRegexCandidates(TStringBuf pattern, const Ydb::Table::FulltextIndexSettings::Analyzers& settings) {
    // Limit work on the optional optimization independently of RE2's matching limits.
    if (pattern.size() > 1024 || (!settings.use_filter_ngram() && !settings.use_filter_edge_ngram())) {
        return {};
    }
    const bool utf8 = UTF8Detect(pattern) == UTF8; // Same default encoding as Re2.Grep/Match.
    re2::RE2::Options options;
    options.set_encoding(utf8 ? re2::RE2::Options::EncodingUTF8 : re2::RE2::Options::EncodingLatin1);
    options.set_log_errors(false);
    re2::RE2 re({pattern.data(), pattern.size()}, options);
    if (!re.ok()) {
        return {}; // The residual matcher owns invalid-pattern diagnostics.
    }
    TExtractor extractor{settings, utf8};
    auto candidates = extractor.Run(re.Regexp());
    if (candidates.Op == EOp::Any && extractor.SawAlternatives) {
        // Keep a useful first-pass plan. Enumerating optional spellings can spend
        // the byte or term budget that another branch needs for its mandatory grams.
        TExtractor expanded{settings, utf8};
        expanded.ExpandAlternatives = true;
        return expanded.Run(re.Regexp());
    }
    return candidates;
}

bool SupportsExactRegexPostings(const Ydb::Table::FulltextIndexSettings::Analyzers& settings) {
    return settings.use_filter_ngram() && !settings.use_filter_lowercase() && !settings.use_filter_stopwords()
        && !settings.use_filter_length() && !settings.use_filter_snowball() && !settings.use_filter_superlemmer();
}

TVector<TString> ExactRegexPostingTerms(TStringBuf pattern, const Ydb::Table::FulltextIndexSettings::Analyzers& settings) {
    if (!SupportsExactRegexPostings(settings) || pattern.empty() || pattern.size() > 1024 ||
        pattern.find_first_of(R"(\.^$?*+()[]{})") != TStringBuf::npos) {
        return {};
    }
    const auto candidates = BuildRegexCandidates(pattern, settings);
    if (candidates.Op != EOp::Term && (candidates.Op != EOp::Or ||
        !AllOf(candidates.Children, [](const auto& child) { return child.Op == EOp::Term; }))) {
        return {};
    }
    // Extraction already proves necessity. A posting also suffices if its unchanged
    // text is a complete alternative. A shared gram by itself is only a candidate.
    TVector<TStringBuf> literals;
    while (!pattern.empty()) {
        literals.push_back(pattern.NextTok('|'));
    }
    auto terms = candidates.UniqueTerms();
    if (!AllOf(terms, [&](const auto& term) { return IsIn(literals, term); })) {
        return {};
    }
    return terms;
}

} // namespace NKikimr::NFulltext
