#pragma once

#include <util/generic/strbuf.h>

namespace NKikimr {

inline bool IsMatchesWildcard(TStringBuf source, TStringBuf wildcard, bool fullMatch = false) {
    size_t srcPos = 0;
    size_t wldPos = 0;
    size_t srcSize = source.size();
    size_t wldSize = wildcard.size();
    size_t starPatternPos = TStringBuf::npos;
    size_t starSourcePos = 0;
    while (wldPos < wldSize) {
        if (wildcard[wldPos] == '*') {
            ++wldPos;
            if (fullMatch) {
                if (wldPos == wldSize) {
                    return true;
                }
                starPatternPos = wldPos;
                starSourcePos = srcPos;
                continue;
            }
            // Keep the legacy search and early success behavior when fullMatch is disabled.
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
            if (!fullMatch || wldPos < wldSize) {
                continue;
            }
            // A finished pattern must also consume the whole source in full-match mode.
            if (srcPos == srcSize) {
                return true;
            }
        }
        if (fullMatch && starPatternPos != TStringBuf::npos && starSourcePos < srcSize) {
            // Retry after the last '*' with one more source character consumed by it.
            wldPos = starPatternPos;
            srcPos = ++starSourcePos;
            continue;
        }
        return false;
    }
    return !fullMatch || srcPos == srcSize;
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
