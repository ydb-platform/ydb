#pragma once

#include "exceptions_mapping.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

#include <util/datetime/base.h>
#include <util/generic/strbuf.h>

namespace NKikimr::NHttpProxy {

struct THttpRequestContext;

TException MapToException(NYdb::EStatus status, const TString& method, size_t issueCode);

TString LogHttpRequestResponseCommonInfoString(const THttpRequestContext& httpContext, TInstant startTime, TStringBuf api, TStringBuf topicPath, TStringBuf method, TStringBuf userSid, int httpCode, TStringBuf httpResponseMessage);

// host is the HTTP Host / :authority value. headers is the raw header blob.
// tlsSecure is true when the connection to http_proxy itself is TLS.
// Origin, highest wins per field:
//   host: RFC 7239 Forwarded host= (first valid, left to right), else first X-Forwarded-Host
//         token that is host[:port] without '/', '#' or '?', else Host.
//   proto: Forwarded proto=, else X-Forwarded-Proto; unknown values fall back to tlsSecure.
//   port: valid X-Forwarded-Port, then port in the chosen host, else the scheme default
//         (80/http, 443/https). Default ports are omitted from the URL.
TString MakeSqsRequestEndpoint(TStringBuf host, TStringBuf headers, bool tlsSecure);
TString MakeSqsRequestEndpoint(const THttpRequestContext& httpContext);

// v1 QueueUrl path from the request target, or empty when the target is not one.
// A literal path is kept. The Java SDK form, where "//" was sent as "/%2F", and the
// form where "//" was collapsed to "/" are restored. The raw request target is not rewritten.
TString QueueUrlPathFromRequestTarget(TStringBuf url);

// HTTP request path used as the database endpoint.
// Query string is ignored; a trailing slash is treated as equivalent to no slash.
// "/" and empty path mean "no database".
// interpretQueueTarget is for SQS operations that are posted to a QueueUrl.
// Data Streams keeps ordinary path canonicalization.
TString ParseDatabasePathFromRequestUrl(TStringBuf url, bool interpretQueueTarget);
TString ParseDatabasePathFromRequestUrl(TStringBuf url);

} // namespace NKikimr::NHttpProxy
