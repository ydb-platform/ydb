#pragma once

#include <util/generic/strbuf.h>

#include <algorithm>

namespace NKikimr {

inline bool MatchWildcardChar(char source, char wildcard) {
    return wildcard == '?' || source == wildcard;
}

inline size_t FindWildcardPart(TStringBuf source, TStringBuf part, size_t srcPos, bool matchToEnd) {
    if (part.size() > source.size() - srcPos) {
        return TStringBuf::npos;
    }
    if (matchToEnd) {
        srcPos = source.size() - part.size();
    }
    const auto found = std::search(source.begin() + srcPos, source.end(), part.begin(), part.end(), MatchWildcardChar);
    if (found == source.end()) {
        return TStringBuf::npos;
    }
    return found - source.begin();
}

inline bool IsMatchesWildcard(TStringBuf source, TStringBuf wildcard, bool fullMatch = false) {
    size_t srcPos = 0;
    size_t wldPos = 0;
    size_t srcSize = source.size();
    size_t wldSize = wildcard.size();
    while (wldPos < wldSize) {
        if (wildcard[wldPos] == '*') {
            ++wldPos;
            size_t partPos = wldPos;
            while (wldPos < wldSize && wildcard[wldPos] != '*') {
                if (!fullMatch && wildcard[wldPos] == '?') {
                    break;
                }
                ++wldPos;
            }
            if (wldPos == partPos) {
                if (fullMatch && wldPos < wldSize) {
                    continue;
                }
                return true;
            }
            TStringBuf part(wildcard.substr(partPos, wldPos - partPos));
            size_t partFound;
            if (fullMatch) {
                partFound = FindWildcardPart(source, part, srcPos, /*matchToEnd*/ wldPos == wldSize);
            } else {
                partFound = source.find(part, srcPos);
            }
            if (partFound == TStringBuf::npos) {
                return false;
            }
            srcPos = partFound + part.size();
            continue;
        }
        if (srcPos < srcSize && MatchWildcardChar(source[srcPos], wildcard[wldPos])) {
            ++srcPos;
            ++wldPos;
            continue;
        } else {
            return false;
        }
    }
    if (fullMatch && srcPos != srcSize) {
        return false;
    }
    return true;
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
