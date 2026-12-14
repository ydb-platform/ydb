#include "utils.h"

#include "http_req.h"

#include <library/cpp/string_utils/quote/quote.h>
#include <ydb/core/base/path.h>
#include <ydb/services/sqs_topic/queue_url/utils.h>

#include <util/string/ascii.h>
#include <util/string/builder.h>
#include <util/string/strip.h>

namespace NKikimr::NHttpProxy {

TException MapToException(NYdb::EStatus status, const TString& method, size_t issueCode) {
    auto IssueCode = static_cast<NYds::EErrorCodes>(issueCode);

    switch(status) {
    case NYdb::EStatus::SUCCESS:
        return TException("", HTTP_OK);
    case NYdb::EStatus::BAD_REQUEST:
        return BadRequestExceptions(method, IssueCode);
    case NYdb::EStatus::UNAUTHORIZED:
        return UnauthorizedExceptions(method, IssueCode);
    case NYdb::EStatus::INTERNAL_ERROR:
        return InternalErrorExceptions(method, IssueCode);
    case NYdb::EStatus::OVERLOADED:
        return OverloadedExceptions(method, IssueCode);
    case NYdb::EStatus::GENERIC_ERROR:
        return GenericErrorExceptions(method, IssueCode);
    case NYdb::EStatus::PRECONDITION_FAILED:
        return PreconditionFailedExceptions(method, IssueCode);
    case NYdb::EStatus::ALREADY_EXISTS:
        return AlreadyExistsExceptions(method, IssueCode);
    case NYdb::EStatus::SCHEME_ERROR:
        return SchemeErrorExceptions(method, IssueCode);
    case NYdb::EStatus::NOT_FOUND:
        return NotFoundExceptions(method, IssueCode);
    case NYdb::EStatus::UNSUPPORTED:
        return UnsupportedExceptions(method, IssueCode);
    case NYdb::EStatus::CLIENT_UNAUTHENTICATED:
        return TException("Unauthenticated", HTTP_BAD_REQUEST);
    case NYdb::EStatus::ABORTED:
        return TException("Aborted", HTTP_BAD_REQUEST);
    case NYdb::EStatus::UNAVAILABLE:
        return TException("Unavailable", HTTP_SERVICE_UNAVAILABLE);
    case NYdb::EStatus::TIMEOUT:
        return TException("RequestExpired", HTTP_BAD_REQUEST);
    case NYdb::EStatus::BAD_SESSION:
        return TException("BadSession", HTTP_BAD_REQUEST);
    case NYdb::EStatus::SESSION_EXPIRED:
        return TException("SessionExpired", HTTP_BAD_REQUEST);
    default:
        return TException("InternalException", HTTP_INTERNAL_SERVER_ERROR);
    }
}

TString LogHttpRequestResponseCommonInfoString(const THttpRequestContext& httpContext, TInstant startTime, TStringBuf api, TStringBuf topicPath, TStringBuf method, TStringBuf userSid, int httpCode, TStringBuf httpResponseMessage) {
    const TDuration duration = TInstant::Now() - startTime;
    TStringBuilder logString;
    logString << "Request done.";
    if (!api.empty()) {
        logString << " Api [" << api << "]";
    }
    if (!method.empty()) {
        logString << " Action [" << method << "]";
    }
    if (!httpContext.UserName.empty()) {
        logString << " User [" << httpContext.UserName << "]";
    }
    if (!httpContext.DatabasePath.empty()) {
        logString << " Database [" << httpContext.DatabasePath << "]";
    }
    if (!topicPath.empty()) {
        logString << " Queue [" << topicPath << "]";
    }
    logString << " IP [" << httpContext.SourceAddress << "] Duration [" << duration.MilliSeconds() << "ms]";
    if (!userSid.empty()) {
        logString << " Subject [" << userSid << "]";
    }
    logString << " Code [" << httpCode << "]";
    if (httpCode != 200) {
        logString << " Response [" << httpResponseMessage << "]";
    }
    return logString;
}

namespace {

TStringBuf FirstForwardedValue(TStringBuf value) {
    return StripString(value.Before(','));
}

TString NormalizeForwardedProto(TStringBuf proto) {
    TStringBuf first = FirstForwardedValue(proto);
    TString scheme;
    scheme.reserve(first.size());
    for (char c : first) {
        scheme.push_back(AsciiToLower(c));
    }
    if (scheme != "http" && scheme != "https") {
        return {};
    }
    return scheme;
}

// Host / X-Forwarded-Host must be host[:port] (or [ipv6]:port). Reject path, query and fragment
// so they cannot leak into QueueUrl as https://evil.com/phishing#/v1/...
bool IsValidRequestHost(TStringBuf host) {
    return !host.empty() && host.find_first_of("/?#") == TStringBuf::npos;
}

} // namespace

TString MakeSqsRequestEndpoint(TStringBuf host, TStringBuf headersBlob, bool tlsSecure) {
    const NHttp::THeaders headers(headersBlob);
    if (TStringBuf forwardedHost = FirstForwardedValue(headers.Get("x-forwarded-host"));
        IsValidRequestHost(forwardedHost))
    {
        host = forwardedHost;
    }
    if (!IsValidRequestHost(host)) {
        return {};
    }
    TString scheme = tlsSecure ? "https" : "http";
    if (TStringBuf proto = headers.Get("x-forwarded-proto"); !proto.empty()) {
        if (TString normalized = NormalizeForwardedProto(proto); !normalized.empty()) {
            scheme = std::move(normalized);
        }
    }
    return TStringBuilder() << scheme << "://" << host;
}

TString MakeSqsRequestEndpoint(const THttpRequestContext& httpContext) {
    if (!httpContext.Request) {
        return {};
    }
    const auto& request = *httpContext.Request;
    const bool tlsSecure = request.Endpoint && request.Endpoint->Secure;
    return MakeSqsRequestEndpoint(request.Host, request.Headers, tlsSecure);
}

namespace {

struct TQueueRequestTarget {
    TString DecodedPath;
    TString Database;
};

TMaybe<TQueueRequestTarget> AcceptQueuePath(TString path) {
    auto parsed = NSqsTopic::ParseQueueUrlPath(path);
    if (!parsed.has_value() || !parsed->Database.StartsWith('/')) {
        return {};
    }
    return TQueueRequestTarget{std::move(path), std::move(parsed->Database)};
}

// A field may contain a literal percent escape, such as the consumer "c%31".
// That path already parses. Decoding it first turns the four bytes into "c1"
// and the length check fails. Java SDK v1's Apache client only rewrites the
// empty segment in "//" to "/%2F" after signing; other bytes stay as they are.
// Try the raw path, then that transport rewrite, and only then a single decode.
TString RestoreSdkDoubleSlash(TStringBuf path) {
    const size_t pos = path.find("/%2F");
    if (pos == TString::npos) {
        return TString{path};
    }
    TString restored;
    restored.reserve(path.size());
    restored.append(path.Head(pos));
    restored.append("//");
    restored.append(path.Tail(pos + 4));
    return restored;
}

TMaybe<TQueueRequestTarget> TryParseQueueRequestTarget(TStringBuf url) {
    const TString raw{url.Before('?')};
    if (auto parsed = AcceptQueuePath(raw)) {
        return parsed;
    }
    if (TString restored = RestoreSdkDoubleSlash(raw); restored != raw) {
        if (auto parsed = AcceptQueuePath(std::move(restored))) {
            return parsed;
        }
    }
    const TString decoded = UrlUnescapeRet(raw);
    if (decoded == raw) {
        return {};
    }
    return AcceptQueuePath(decoded);
}

} // namespace

TString QueueUrlPathFromRequestTarget(TStringBuf url) {
    if (auto target = TryParseQueueRequestTarget(url)) {
        return target->DecodedPath;
    }
    return {};
}

TString ParseDatabasePathFromRequestUrl(TStringBuf url, bool interpretQueueTarget) {
    const TStringBuf rawPath = url.Before('?');
    if (interpretQueueTarget) {
        if (auto target = TryParseQueueRequestTarget(url)) {
            return target->Database;
        }
    }
    return CanonizePath(TString{rawPath});
}

TString ParseDatabasePathFromRequestUrl(TStringBuf url) {
    return ParseDatabasePathFromRequestUrl(url, true);
}

} // namespace NKikimr::NHttpProxy
