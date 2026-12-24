#include "cracked_page.h"

#include <ydb/library/actors/http/http.h>

#include <contrib/libs/re2/re2/re2.h>
#include <library/cpp/string_utils/url/url.h>

#include <util/network/socket.h>
#include <util/string/ascii.h>
#include <util/string/cast.h>
#include <util/string/subst.h>

namespace NMVP {

namespace {

struct TProxyHost {
    TStringBuf Host;
    TStringBuf Port;
};

bool SplitProxyHost(TStringBuf authority, TProxyHost& result) {
    if (authority.empty()) {
        return false;
    }

    size_t hostEnd = authority.find(':');
    if (authority.StartsWith('[')) {
        const size_t closingBracket = authority.find(']');
        if (closingBracket == TStringBuf::npos) {
            return false;
        }
        hostEnd = closingBracket + 1;
    }

    if (hostEnd == TStringBuf::npos || hostEnd == authority.size()) {
        result = {authority, {}};
        return true;
    }
    if (hostEnd == 0 || authority[hostEnd] != ':') {
        return false;
    }
    result = {authority.substr(0, hostEnd), authority.substr(hostEnd + 1)};
    return !result.Port.empty() && result.Port.find(':') == TStringBuf::npos;
}

bool IsValidProxyHost(const TProxyHost& target) {
    if (target.Host.StartsWith('[')) {
        const TString address(target.Host.substr(1, target.Host.size() - 2));
        in6_addr parsed;
        if (address.find('\0') != TString::npos || inet_pton(AF_INET6, address.c_str(), &parsed) != 1) {
            return false;
        }
    } else {
        for (const char c : target.Host) {
            if (!IsAsciiAlnum(c) && c != '-' && c != '_' && c != '.') {
                return false;
            }
        }
    }

    if (!target.Port.empty()) {
        for (const char c : target.Port) {
            if (!IsAsciiDigit(c)) {
                return false;
            }
        }
        ui16 port = 0;
        if (!TryFromString(target.Port, port) || port == 0) {
            return false;
        }
    }
    return true;
}

bool MatchesFullWildcard(TStringBuf value, TStringBuf pattern) {
    if (pattern.find_first_of("*?") == TStringBuf::npos) {
        return AsciiEqualsIgnoreCase(value, pattern);
    }

    std::string expression = RE2::QuoteMeta(re2::StringPiece(pattern.data(), pattern.size()));
    SubstGlobal(expression, "\\*", ".*");
    SubstGlobal(expression, "\\?", ".");
    RE2::Options options;
    options.set_case_sensitive(false);
    options.set_log_errors(false);
    const RE2 regex(expression, options);
    return RE2::FullMatch(re2::StringPiece(value.data(), value.size()), regex);
}

bool MatchesProxyHost(const TProxyHost& target, const TProxyHost& allowed) {
    // A host-only rule allows any valid port; an explicit port is matched in full.
    if (!allowed.Port.empty()
        && (target.Port.empty() || !MatchesFullWildcard(target.Port, allowed.Port)))
    {
        return false;
    }
    return MatchesFullWildcard(target.Host, allowed.Host);
}

} // namespace

TCrackedPage::ESchemeKind TCrackedPage::ParseScheme(TStringBuf scheme) {
    const TString normalized = to_lower(TString(scheme));
    if (normalized.empty()) {
        return ESchemeKind::Empty;
    }
    if (normalized == "http") {
        return ESchemeKind::Http;
    }
    if (normalized == "https") {
        return ESchemeKind::Https;
    }
    if (normalized == "grpc") {
        return ESchemeKind::Grpc;
    }
    if (normalized == "grpcs") {
        return ESchemeKind::Grpcs;
    }
    return ESchemeKind::Unknown;
}

TCrackedPage::TParsedValues TCrackedPage::Parse(TStringBuf url) {
    TParsedValues parsedValues;
    parsedValues.Url = url;

    TStringBuf scheme;
    TStringBuf host;
    TStringBuf uri;
    parsedValues.Parsed = NHttp::CrackURL(parsedValues.Url, scheme, host, uri);
    if (parsedValues.Parsed) {
        parsedValues.Scheme = scheme;
        parsedValues.Host = host;
        parsedValues.Uri = uri;
    }

    return parsedValues;
}

TCrackedPage::TCrackedPage(TParsedValues&& parsedValues)
    : Url(std::move(parsedValues.Url))
    , Scheme(std::move(parsedValues.Scheme))
    , Host(std::move(parsedValues.Host))
    , Uri(std::move(parsedValues.Uri))
    , Parsed(parsedValues.Parsed)
    , SchemeKind(Parsed ? ParseScheme(Scheme) : ESchemeKind::Unknown)
{}

TCrackedPage::TCrackedPage(TStringBuf url)
    : TCrackedPage(Parse(url))
{}

TCrackedPage::TCrackedPage(const NHttp::THttpIncomingRequestPtr& request)
    : TCrackedPage(request->URL.SubStr(1))
{}

bool TCrackedPage::IsParsed() const {
    return Parsed;
}

bool TCrackedPage::IsSecureScheme() const {
    return SchemeKind == ESchemeKind::Https || SchemeKind == ESchemeKind::Grpcs;
}

bool TCrackedPage::IsGrpcSchemeAllowed() const {
    return SchemeKind == ESchemeKind::Empty || SchemeKind == ESchemeKind::Grpc || SchemeKind == ESchemeKind::Grpcs;
}

bool TCrackedPage::IsHttpSchemeAllowed() const {
    return SchemeKind == ESchemeKind::Empty || SchemeKind == ESchemeKind::Http || SchemeKind == ESchemeKind::Https;
}

bool TCrackedPage::IsRequestedHostAllowed(const std::vector<TString>& allowedProxyHosts) const {
    if (!IsParsed()) {
        return false;
    }
    TProxyHost target;
    if (!SplitProxyHost(Host, target) || !IsValidProxyHost(target)) {
        return false;
    }

    for (const TString& pattern : allowedProxyHosts) {
        TProxyHost allowed;
        if (!SplitProxyHost(pattern, allowed)) {
            continue;
        }
        if (MatchesProxyHost(target, allowed)) {
            return true;
        }
    }
    return false;
}

bool TCrackedPage::TryGetHostAndPort(TStringBuf& scheme, TStringBuf& host, ui16& port) const {
    return TryGetSchemeHostAndPort(Url, scheme, host, port);
}

} // namespace NMVP
