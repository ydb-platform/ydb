#pragma once

#include <util/generic/strbuf.h>

namespace NKikimr {

inline bool IsMatchesWildcard(TStringBuf source, TStringBuf wildcard) {
    size_t srcPos = 0;
    size_t wldPos = 0;
    size_t srcSize = source.size();
    size_t wldSize = wildcard.size();
    while(wldPos < wldSize) {
        if (wildcard[wldPos] == '*') {
            ++wldPos;
            size_t partPos = wldPos;
            while (wldPos < wldSize && wildcard[wldPos] != '*' && wildcard[wldPos] != '?') {
                ++wldPos;
            }
            if (wldPos == partPos) {
                return true;
            }
            TStringBuf part(wildcard.substr(partPos, wldPos - partPos));
            size_t partFound = source.find(part, srcPos);
            if (partFound == TStringBuf::npos) {
                return false;
            }
            srcPos = partFound + part.size();
            continue;
        }
        if (srcPos < srcSize && (wildcard[wldPos] == '?' || source[srcPos] == wildcard[wldPos])) {
            ++srcPos;
            ++wldPos;
            continue;
        } else {
            return false;
        }
    }
    return true;
}

inline bool IsMatchesWildcardFull(TStringBuf source, TStringBuf wildcard) {
    size_t srcPos = 0;
    size_t wldPos = 0;
    size_t starPatternPos = TStringBuf::npos;
    size_t starSourcePos = 0;
    while (srcPos < source.size()) {
        if (wldPos < wildcard.size() && wildcard[wldPos] == '*') {
            starPatternPos = ++wldPos;
            starSourcePos = srcPos;
        } else if (wldPos < wildcard.size()
            && (wildcard[wldPos] == '?' || wildcard[wldPos] == source[srcPos]))
        {
            ++srcPos;
            ++wldPos;
        } else if (starPatternPos != TStringBuf::npos) {
            // Retry after the last '*' with one more source character consumed by it.
            wldPos = starPatternPos;
            srcPos = ++starSourcePos;
        } else {
            return false;
        }
    }
    while (wldPos < wildcard.size() && wildcard[wldPos] == '*') {
        ++wldPos;
    }
    return wldPos == wildcard.size();
}

inline bool IsMatchesWildcard(TStringBuf source, TStringBuf wildcard, bool fullMatch) {
    if (fullMatch) {
        return IsMatchesWildcardFull(source, wildcard);
    }
    return IsMatchesWildcard(source, wildcard);
}

inline bool IsMatchesWildcards(TStringBuf source, TStringBuf wildcards) {
    while (!wildcards.empty()) {
        if (IsMatchesWildcard(source, wildcards.NextTok(','))) {
            return true;
        }
    }
    return false;
}

} // NKikimr
