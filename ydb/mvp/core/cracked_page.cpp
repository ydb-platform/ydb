#include "cracked_page.h"

#include <ydb/core/util/wildcard.h>
#include <ydb/library/actors/http/http.h>

#include <library/cpp/string_utils/url/url.h>

#include <util/string/ascii.h>

namespace NMVP {

namespace {

bool HasExplicitPort(TStringBuf address) {
    const size_t firstColon = address.find(':');
    if (firstColon == TStringBuf::npos) {
        return false;
    }
    const size_t lastColon = address.rfind(':');
    if (firstColon == lastColon) {
        return true; // hostname:port
    }
    // IPv6 colons belong to the hostname; a port follows the closing bracket.
    const size_t closingBracket = address.rfind(']');
    return closingBracket != TStringBuf::npos && closingBracket < lastColon;
}

} // namespace

TAllowedProxyHost::TAllowedProxyHost(TString pattern)
    : Pattern(std::move(pattern))
    , HasPort(HasExplicitPort(Pattern))
{
    ui16 port = 0;
    NHttp::CrackAddress(Pattern, Hostname, port);
}

TAllowedProxyHost::TAllowedProxyHost(const char* pattern)
    : TAllowedProxyHost(TString(pattern))
{}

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

bool TCrackedPage::IsRequestedHostAllowed(const std::vector<TAllowedProxyHost>& allowedProxyHosts) const {
    if (!IsParsed()) {
        return false;
    }
    // Check the hostname parsed by the same function as in the HTTP resolver.
    TString hostname;
    ui16 port = 0;
    NHttp::CrackAddress(Host, hostname, port);

    for (const TAllowedProxyHost& allowedHost : allowedProxyHosts) {
        if (!NKikimr::IsMatchesWildcard(hostname, allowedHost.Hostname, /*fullMatch*/ true)) {
            continue;
        }
        // Host-only rules allow any port. Rules with a port must also match it.
        if (allowedHost.HasPort && !NKikimr::IsMatchesWildcard(Host, allowedHost.Pattern, /*fullMatch*/ true)) {
            continue;
        }
        return true;
    }
    return false;
}

bool TCrackedPage::TryGetHostAndPort(TStringBuf& scheme, TStringBuf& host, ui16& port) const {
    return TryGetSchemeHostAndPort(Url, scheme, host, port);
}

} // namespace NMVP
