#include "regexp.h"

namespace NKikimr::NBackup {

std::vector<TRegExMatch> CombineRegexps(const google::protobuf::RepeatedPtrField<TString>& regexps) {
    // Combining can renumber captures or change the target of recursion.
    // PCRE verbs can affect sibling alternatives. Scan conservatively, even for literal occurrences.
    static const TRegExMatch unsafeToCombineSyntax(R"(\\[1-9gk]|\(\?(?:[0-9R&(]|[+-][0-9]|P[=>])|\(\*)");

    std::vector<TRegExMatch> compiled;
    compiled.reserve(regexps.size());

    size_t estimatedCombinedSize = 0;
    bool needsIndependentMatching = false;
    for (const auto& regexp : regexps) {
        if (regexp) {
            compiled.emplace_back(regexp); // can throw
            estimatedCombinedSize += regexp.size() + 5; // wrap each regexp with (?:...)
            needsIndependentMatching = needsIndependentMatching || unsafeToCombineSyntax.Match(regexp.c_str());
        }
    }

    if (compiled.empty() || needsIndependentMatching) {
        return compiled;
    }

    TString combined;
    combined.reserve(estimatedCombinedSize);

    for (const auto& regexp : regexps) {
        if (!regexp) {
            continue;
        }
        if (!combined.empty()) {
            combined.append("|");
        }
        combined.append("(?:");
        combined.append(regexp);
        combined.append(")");
    }

    try {
        std::vector<TRegExMatch> result;
        result.emplace_back(combined);
        return result;
    } catch (const std::exception&) { // combined expression can't be compiled - fallback to separate regexps
        return compiled;
    }
}

} // namespace NKikimr::NBackup
