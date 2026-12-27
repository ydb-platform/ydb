#include <ydb/core/http_proxy/http_req.h>
#include <ydb/core/http_proxy/utils.h>
#include <ydb/core/base/path.h>

#include <ydb/library/actors/http/http.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/ptr.h>
#include <util/string/builder.h>

using namespace NKikimr::NHttpProxy;

Y_UNIT_TEST_SUITE(SqsRequestEndpoint) {
    Y_UNIT_TEST(EmptyHostWithoutForwardedHost) {
        UNIT_ASSERT_VALUES_EQUAL(MakeSqsRequestEndpoint("", "", false), "");
        UNIT_ASSERT_VALUES_EQUAL(MakeSqsRequestEndpoint("", "X-Forwarded-Proto: https\r\n", false), "");
    }

    Y_UNIT_TEST(ForwardedHeaderPresenceMatrix) {
        struct TCase {
            const char* Name;
            TStringBuf Host;
            TStringBuf Headers;
            bool Tls;
            TStringBuf Expected;
        };

        const TCase cases[] = {
            // No headers at all
            {"empty", "", "", false, ""},
            {"empty_tls", "", "", true, ""},

            // Host only
            {"host_port", "backend.internal:8771", "", false, "http://backend.internal:8771"},
            {"host_port_tls", "backend.internal:8771", "", true, "https://backend.internal:8771"},
            {"host", "backend.internal", "", false, "http://backend.internal"},
            {"host_tls", "backend.internal", "", true, "https://backend.internal"},

            // Only X-Forwarded-Host
            {"xfh", "backend.internal:8771",
             "X-Forwarded-Host: example.com\r\n", false, "http://example.com"},
            {"xfh_port", "backend.internal:8771",
             "X-Forwarded-Host: example.com:8080\r\n", false, "http://example.com:8080"},
            {"xfh_empty_host", "",
             "X-Forwarded-Host: example.com\r\n", false, "http://example.com"},
            {"xfh_port_empty_host", "",
             "X-Forwarded-Host: example.com:8080\r\n", false, "http://example.com:8080"},

            // Only X-Forwarded-Port
            {"xfp_overrides_host_port", "backend.internal:8771",
             "X-Forwarded-Port: 8443\r\n", false, "http://backend.internal:8443"},
            {"xfp_on_host", "backend.internal",
             "X-Forwarded-Port: 8443\r\n", false, "http://backend.internal:8443"},
            {"xfp_empty_host", "",
             "X-Forwarded-Port: 8443\r\n", false, ""},

            // Only X-Forwarded-Proto
            {"xproto_https", "backend.internal:8771",
             "X-Forwarded-Proto: https\r\n", false, "https://backend.internal:8771"},
            {"xproto_https_host", "backend.internal",
             "X-Forwarded-Proto: https\r\n", false, "https://backend.internal"},
            {"xproto_http_overrides_tls", "backend.internal:8771",
             "X-Forwarded-Proto: http\r\n", true, "http://backend.internal:8771"},
            {"xproto_empty_host", "",
             "X-Forwarded-Proto: https\r\n", false, ""},

            // X-Forwarded-Host + X-Forwarded-Port
            {"xfh_xfp", "backend.internal:8771",
             "X-Forwarded-Host: example.com\r\n"
             "X-Forwarded-Port: 8443\r\n",
             false, "http://example.com:8443"},
            {"xfh_port_xfp", "backend.internal:8771",
             "X-Forwarded-Host: example.com:8080\r\n"
             "X-Forwarded-Port: 8443\r\n",
             false, "http://example.com:8443"},
            {"xfh_xfp_empty_host", "",
             "X-Forwarded-Host: example.com\r\n"
             "X-Forwarded-Port: 8443\r\n",
             false, "http://example.com:8443"},

            // X-Forwarded-Host + X-Forwarded-Proto
            {"xfh_xproto", "backend.internal:8771",
             "X-Forwarded-Host: example.com\r\n"
             "X-Forwarded-Proto: https\r\n",
             false, "https://example.com"},
            {"xfh_port_xproto", "backend.internal:8771",
             "X-Forwarded-Host: example.com:8080\r\n"
             "X-Forwarded-Proto: https\r\n",
             false, "https://example.com:8080"},
            {"xfh_xproto_empty_host", "",
             "X-Forwarded-Host: example.com\r\n"
             "X-Forwarded-Proto: https\r\n",
             false, "https://example.com"},

            // X-Forwarded-Port + X-Forwarded-Proto
            {"xfp_xproto", "backend.internal:8771",
             "X-Forwarded-Port: 8443\r\n"
             "X-Forwarded-Proto: https\r\n",
             false, "https://backend.internal:8443"},
            {"xfp_xproto_host", "backend.internal",
             "X-Forwarded-Port: 8443\r\n"
             "X-Forwarded-Proto: https\r\n",
             false, "https://backend.internal:8443"},
            {"xfp_default_https", "backend.internal",
             "X-Forwarded-Port: 443\r\n"
             "X-Forwarded-Proto: https\r\n",
             false, "https://backend.internal"},
            {"xfp_xproto_empty_host", "",
             "X-Forwarded-Port: 8443\r\n"
             "X-Forwarded-Proto: https\r\n",
             false, ""},

            // All three
            {"all", "backend.internal:8771",
             "X-Forwarded-Host: example.com\r\n"
             "X-Forwarded-Port: 8443\r\n"
             "X-Forwarded-Proto: https\r\n",
             false, "https://example.com:8443"},
            {"all_xfh_port_overridden", "backend.internal:8771",
             "X-Forwarded-Host: example.com:8080\r\n"
             "X-Forwarded-Port: 8443\r\n"
             "X-Forwarded-Proto: https\r\n",
             false, "https://example.com:8443"},
            {"all_default_https_port", "backend.internal:8771",
             "X-Forwarded-Host: example.com\r\n"
             "X-Forwarded-Port: 443\r\n"
             "X-Forwarded-Proto: https\r\n",
             false, "https://example.com"},
            {"all_empty_host", "",
             "X-Forwarded-Host: example.com\r\n"
             "X-Forwarded-Port: 8443\r\n"
             "X-Forwarded-Proto: https\r\n",
             false, "https://example.com:8443"},
        };

        for (const auto& c : cases) {
            UNIT_ASSERT_VALUES_EQUAL_C(
                MakeSqsRequestEndpoint(c.Host, c.Headers, c.Tls),
                c.Expected,
                c.Name);
        }
    }

    Y_UNIT_TEST(Rfc7239ForwardedPresenceMatrix) {
        struct TCase {
            const char* Name;
            TStringBuf Host;
            TStringBuf Headers;
            bool Tls;
            TStringBuf Expected;
        };

        const TCase cases[] = {
            // No Forwarded header
            {"no_forwarded", "backend.internal:8771", "", false, "http://backend.internal:8771"},

            // Only host=
            {"host", "backend.internal:8771",
             "Forwarded: host=example.com\r\n", false, "http://example.com"},
            {"host_port_quoted", "backend.internal:8771",
             "Forwarded: host=\"example.com:8080\"\r\n", false, "http://example.com:8080"},
            {"host_port_unquoted", "backend.internal:8771",
             "Forwarded: host=example.com:8080\r\n", false, "http://example.com:8080"},
            {"host_empty_request_host", "",
             "Forwarded: host=example.com\r\n", false, "http://example.com"},

            // Only proto=
            {"proto_https", "backend.internal:8771",
             "Forwarded: proto=https\r\n", false, "https://backend.internal:8771"},
            {"proto_http_overrides_tls", "backend.internal:8771",
             "Forwarded: proto=http\r\n", true, "http://backend.internal:8771"},
            {"proto_empty_request_host", "",
             "Forwarded: proto=https\r\n", false, ""},

            // host= + proto=
            {"host_proto", "backend.internal:8771",
             "Forwarded: host=example.com;proto=https\r\n", false, "https://example.com"},
            {"host_port_proto", "backend.internal:8771",
             "Forwarded: host=\"example.com:8080\";proto=https\r\n", false, "https://example.com:8080"},
            {"proto_then_host", "backend.internal:8771",
             "Forwarded: proto=https;host=example.com\r\n", false, "https://example.com"},
            {"host_proto_empty_request_host", "",
             "Forwarded: host=example.com;proto=https\r\n", false, "https://example.com"},

            // for= / by= ignored
            {"for_by_ignored", "backend.internal:8771",
             "Forwarded: for=192.0.2.43;by=203.0.113.60;host=example.com;proto=https\r\n",
             false, "https://example.com"},

            // RFC 7.5 chain: first element has only for=, host/proto on a later element
            {"rfc_example_chain", "backend.internal:8771",
             "Forwarded: for=192.0.2.43, for=198.51.100.17;by=203.0.113.60;proto=http;host=example.com\r\n",
             false, "http://example.com"},

            // First host=/proto= wins
            {"first_element_wins", "backend.internal:8771",
             "Forwarded: host=first.example;proto=http, host=second.example;proto=https\r\n",
             false, "http://first.example"},

            // Quoted proto, case-insensitive names
            {"quoted_proto_case", "backend.internal:8771",
             "Forwarded: Host=example.com;PROTO=\"HTTPS\"\r\n", false, "https://example.com"},

            // Whitespace around tokens
            {"ows", "backend.internal:8771",
             "Forwarded: for=192.0.2.43; host=\"example.com:8080\"; proto=https\r\n",
             false, "https://example.com:8080"},

            // IPv6 host must be quoted
            {"ipv6_host_port", "backend.internal:8771",
             "Forwarded: host=\"[2001:db8:cafe::17]:8080\";proto=https\r\n",
             false, "https://[2001:db8:cafe::17]:8080"},

            // Multiple Forwarded header fields (RFC 7.1)
            {"split_headers", "backend.internal:8771",
             "Forwarded: for=192.0.2.43\r\n"
             "Forwarded: host=example.com;proto=https\r\n",
             false, "https://example.com"},

            // Invalid host falls back to X-Forwarded-Host / Host
            {"invalid_host_fallback_xfh", "backend.internal:8771",
             "Forwarded: host=evil.com/phishing\r\n"
             "X-Forwarded-Host: example.com\r\n",
             false, "http://example.com"},
            {"invalid_host_fallback_host", "backend.internal:8771",
             "Forwarded: host=evil.com/phishing\r\n",
             false, "http://backend.internal:8771"},

            // Unknown proto falls back to X-Forwarded-Proto / TLS
            {"unknown_proto_fallback_xfp", "backend.internal:8771",
             "Forwarded: host=example.com;proto=ftp\r\n"
             "X-Forwarded-Proto: https\r\n",
             false, "https://example.com"},

            // Forwarded overrides X-Forwarded-*
            {"overrides_xfh", "backend.internal:8771",
             "Forwarded: host=rfc.example\r\n"
             "X-Forwarded-Host: xfh.example\r\n",
             false, "http://rfc.example"},
            {"overrides_xproto", "backend.internal:8771",
             "Forwarded: host=example.com;proto=https\r\n"
             "X-Forwarded-Proto: http\r\n",
             false, "https://example.com"},

            // X-Forwarded-Port still wins over port in Forwarded host
            {"xfp_overrides_rfc_host_port", "backend.internal:8771",
             "Forwarded: host=\"example.com:8080\";proto=https\r\n"
             "X-Forwarded-Port: 8443\r\n",
             false, "https://example.com:8443"},

            // Forwarded host without port + X-Forwarded-Port
            {"rfc_host_xfp", "backend.internal:8771",
             "Forwarded: host=example.com\r\n"
             "X-Forwarded-Port: 8080\r\n",
             false, "http://example.com:8080"},

            // Default ports omitted
            {"default_https_omitted", "backend.internal:8771",
             "Forwarded: host=example.com;proto=https\r\n",
             false, "https://example.com"},
            {"explicit_443_omitted", "backend.internal:8771",
             "Forwarded: host=\"example.com:443\";proto=https\r\n",
             false, "https://example.com"},
        };

        for (const auto& c : cases) {
            UNIT_ASSERT_VALUES_EQUAL_C(
                MakeSqsRequestEndpoint(c.Host, c.Headers, c.Tls),
                c.Expected,
                c.Name);
        }
    }

    Y_UNIT_TEST(Rfc7239ForwardedFullString) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "Forwarded: for=192.0.2.60;host=\"mysite.com:8080\";proto=http;by=8.8.8.8\r\n",
                false),
            "http://mysite.com:8080");
    }

    Y_UNIT_TEST(UsesHostAndPlainHttp) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint("sqs.ydb.test:8443", "", false),
            "http://sqs.ydb.test:8443");
    }

    Y_UNIT_TEST(UsesTlsWhenEndpointIsSecure) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint("sqs.ydb.test:8443", "", true),
            "https://sqs.ydb.test:8443");
    }

    Y_UNIT_TEST(PrefersForwardedHostAndProto) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "vla5-2135.lbkx.example.net:8771",
                "X-Forwarded-Host: lbkx.example.net:8443\r\n"
                "X-Forwarded-Proto: HTTPS\r\n",
                false),
            "https://lbkx.example.net:8443");
    }

    Y_UNIT_TEST(AcceptsForwardedHostWithDomainAndNonStandardPort) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com:8080\r\n",
                false),
            "http://example.com:8080");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com:8080\r\n"
                "X-Forwarded-Proto: https\r\n",
                false),
            "https://example.com:8080");
    }

    Y_UNIT_TEST(PrefersForwardedPortOverHostPort) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com:8080\r\n"
                "X-Forwarded-Port: 9090\r\n",
                false),
            "http://example.com:9090");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com:8080\r\n"
                "X-Forwarded-Port: 8443\r\n"
                "X-Forwarded-Proto: https\r\n",
                false),
            "https://example.com:8443");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com\r\n"
                "X-Forwarded-Port: 8080\r\n",
                false),
            "http://example.com:8080");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Port: 8443\r\n",
                false),
            "http://backend.internal:8443");
    }

    Y_UNIT_TEST(TakesFirstForwardedPortToken) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com:8080\r\n"
                "X-Forwarded-Port: 8443, 8771\r\n",
                false),
            "http://example.com:8443");
    }

    Y_UNIT_TEST(IgnoresInvalidForwardedPortAndUsesHostPort) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com:8080\r\n"
                "X-Forwarded-Port: abc\r\n",
                false),
            "http://example.com:8080");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com:8080\r\n"
                "X-Forwarded-Port: 0\r\n",
                false),
            "http://example.com:8080");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com:8080\r\n"
                "X-Forwarded-Port: 65536\r\n",
                false),
            "http://example.com:8080");
    }

    Y_UNIT_TEST(UsesDefaultPortFromProtoWhenNoPortSpecified) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com\r\n"
                "X-Forwarded-Proto: https\r\n",
                false),
            "https://example.com");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com\r\n"
                "X-Forwarded-Proto: http\r\n",
                false),
            "http://example.com");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com\r\n"
                "X-Forwarded-Port: 443\r\n"
                "X-Forwarded-Proto: https\r\n",
                false),
            "https://example.com");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com\r\n"
                "X-Forwarded-Port: 80\r\n"
                "X-Forwarded-Proto: http\r\n",
                false),
            "http://example.com");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend.internal:8771",
                "X-Forwarded-Host: example.com\r\n"
                "X-Forwarded-Port: 443\r\n"
                "X-Forwarded-Proto: http\r\n",
                false),
            "http://example.com:443");
    }

    Y_UNIT_TEST(TakesFirstForwardedTokenAndLowercasesProto) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend:8771",
                "X-Forwarded-Host: lbkx.example.net:8443, backend:8771\r\n"
                "X-Forwarded-Proto: HTTPS, http\r\n",
                false),
            "https://lbkx.example.net:8443");
    }

    Y_UNIT_TEST(IgnoresInvalidForwardedHostAndUsesRequestHost) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "sqs.ydb.test:8443",
                "X-Forwarded-Host: evil.com/phishing#\r\n",
                false),
            "http://sqs.ydb.test:8443");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "sqs.ydb.test:8443",
                "X-Forwarded-Host: evil.com?next=1\r\n",
                true),
            "https://sqs.ydb.test:8443");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "evil.com/phishing#",
                "X-Forwarded-Host: evil.com/phishing#\r\n",
                false),
            "");
    }

    Y_UNIT_TEST(IgnoresUnknownForwardedProtoAndUsesConnectionScheme) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "sqs.ydb.test:8443",
                "X-Forwarded-Proto: ftp\r\n",
                false),
            "http://sqs.ydb.test:8443");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "sqs.ydb.test:8443",
                "X-Forwarded-Proto: FTP, https\r\n",
                true),
            "https://sqs.ydb.test:8443");
    }

    Y_UNIT_TEST(ParsedHttpRequestWithTlsEndpoint) {
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        endpoint->Secure = true;
        const TString raw =
            "POST / HTTP/1.1\r\n"
            "Host: vla5-2135.lbkx.example.net:8771\r\n"
            "X-Forwarded-Host: lbkx.example.net:8443\r\n"
            "X-Forwarded-Proto: HTTPS, http\r\n"
            "\r\n";
        auto request = MakeIntrusive<NHttp::THttpIncomingRequest>(
            raw, endpoint, NHttp::THttpConfig::SocketAddressType{});
        const bool tlsSecure = request->Endpoint && request->Endpoint->Secure;
        UNIT_ASSERT(tlsSecure);
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(request->Host, request->Headers, tlsSecure),
            "https://lbkx.example.net:8443");
    }

    Y_UNIT_TEST(ParsedHttpRequestPrefersForwardedPort) {
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        endpoint->Secure = false;
        const TString raw =
            "POST / HTTP/1.1\r\n"
            "Host: vla5-2135.lbkx.example.net:8771\r\n"
            "X-Forwarded-Host: example.com:8080\r\n"
            "X-Forwarded-Port: 8443\r\n"
            "X-Forwarded-Proto: https\r\n"
            "\r\n";
        auto request = MakeIntrusive<NHttp::THttpIncomingRequest>(
            raw, endpoint, NHttp::THttpConfig::SocketAddressType{});
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(request->Host, request->Headers, false),
            "https://example.com:8443");
    }

    Y_UNIT_TEST(ParsedHttpRequestRfc7239Forwarded) {
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        endpoint->Secure = false;
        const TString raw =
            "POST / HTTP/1.1\r\n"
            "Host: vla5-2135.lbkx.example.net:8771\r\n"
            "Forwarded: for=192.0.2.43, for=198.51.100.17;host=\"lbkx.example.net:8443\";proto=https\r\n"
            "X-Forwarded-Host: ignored.example\r\n"
            "X-Forwarded-Proto: http\r\n"
            "\r\n";
        auto request = MakeIntrusive<NHttp::THttpIncomingRequest>(
            raw, endpoint, NHttp::THttpConfig::SocketAddressType{});
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(request->Host, request->Headers, false),
            "https://lbkx.example.net:8443");
    }
}

Y_UNIT_TEST_SUITE(DatabasePathFromRequestUrl) {
    Y_UNIT_TEST(EmptyAndRoot) {
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(""), "");
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl("/"), "");
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl("/?folderId=abc"), "");
    }

    Y_UNIT_TEST(StripsTrailingSlash) {
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl("/Root"), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl("/Root/"), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl("/Root/?folderId=abc"), "/Root");
    }

    Y_UNIT_TEST(FederationEndpoint) {
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/Root/logbroker-federation/thist"),
            "/Root/logbroker-federation/thist");
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/Root/logbroker-federation/thist/"),
            "/Root/logbroker-federation/thist");
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/Root/federation/"),
            "/Root/federation");
    }

    Y_UNIT_TEST(QueueUrlPath) {
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/v1/5//Root/16/ExampleQueueName/16/ydb-sqs-consumer"),
            "/Root");
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/v1/5//Root/16/ExampleQueueName/16/ydb-sqs-consumer?Action=SendMessage"),
            "/Root");
        // /Root/federation is 16 bytes, so the length prefix is followed by "//".
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/v1/16//Root/federation/5/topic/8/consumer"),
            "/Root/federation");
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/v1/not-a-queue"),
            "/v1/not-a-queue");
    }

    Y_UNIT_TEST(PercentEncodedDatabaseSlash) {
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/v1/5/%2FRoot/16/ExampleQueueName/16/ydb-sqs-consumer"),
            "/Root");
        // The SDK rewrites only "//", so the slash inside "/Root/federation" stays.
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/v1/16/%2FRoot/federation/5/topic/8/consumer?Action=SendMessage"),
            "/Root/federation");
        UNIT_ASSERT_VALUES_EQUAL(
            QueueUrlPathFromRequestTarget("/v1/5/%2FRoot/16/ExampleQueueName/16/ydb-sqs-consumer?Action=SendMessage"),
            "/v1/5//Root/16/ExampleQueueName/16/ydb-sqs-consumer");
        // "%252F" is not the SDK rewrite of "//", so it is not a queue target.
        const TStringBuf doubleEncoded = "/v1/5/%252FRoot/16/ExampleQueueName/16/ydb-sqs-consumer";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(doubleEncoded), doubleEncoded);
        UNIT_ASSERT(QueueUrlPathFromRequestTarget(doubleEncoded).empty());
    }

    Y_UNIT_TEST(PercentEncodedAbsoluteTopicSlash) {
        // GetQueueUrl of the absolute topic name /Root/q. The SDK escapes both "//".
        constexpr TStringBuf wire = "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer?Action=SendMessage";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(wire), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(QueueUrlPathFromRequestTarget(wire), "/v1/5//Root/7//Root/q/16/ydb-sqs-consumer");
    }

    Y_UNIT_TEST(CollapsedSlashes) {
        constexpr TStringBuf relativeTopic = "/v1/16/Root/federation/5/topic/8/consumer?Action=SendMessage";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(relativeTopic), "/Root/federation");
        UNIT_ASSERT_VALUES_EQUAL(QueueUrlPathFromRequestTarget(relativeTopic), "/v1/16//Root/federation/5/topic/8/consumer");

        constexpr TStringBuf absoluteTopic = "/v1/5/Root/7/Root/q/16/ydb-sqs-consumer";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(absoluteTopic), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(QueueUrlPathFromRequestTarget(absoluteTopic), "/v1/5//Root/7//Root/q/16/ydb-sqs-consumer");

        // The consumer is the literal "%2Fc", not the Java SDK escape.
        constexpr TStringBuf literalEscape = "/v1/5/Root/1/q/4/%2Fc";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(literalEscape), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(QueueUrlPathFromRequestTarget(literalEscape), "/v1/5//Root/1/q/4/%2Fc");

        // Data Streams still reads the same path as a database.
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(absoluteTopic, false), absoluteTopic);

        // The length does not match, so this is not a queue target.
        constexpr TStringBuf wrongLength = "/v1/6/Root/1/q/1/c";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(wrongLength), wrongLength);
        UNIT_ASSERT(QueueUrlPathFromRequestTarget(wrongLength).empty());
    }

    Y_UNIT_TEST(LiteralPercentInFieldIsNotDecoded) {
        // Four literal bytes. Decoding first would turn them into "c1".
        constexpr TStringBuf path = "/v1/5//Root/1/q/4/c%31";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(path), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(QueueUrlPathFromRequestTarget(path), path);

        // The SDK transport rewrites only "//" to "/%2F" and leaves "c%31" in place.
        constexpr TStringBuf wire = "/v1/5/%2FRoot/1/q/4/c%31";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(wire), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(QueueUrlPathFromRequestTarget(wire), path);
    }

    Y_UNIT_TEST(RelativeDatabaseIsNotAQueueTarget) {
        // On a cluster with domain v1 this is a database path. The length-prefixed
        // reader would otherwise return the relative name "prod".
        constexpr TStringBuf dataStreamsPath = "/v1/4/prod/5/queue/4/live";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(dataStreamsPath, true), dataStreamsPath);
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(dataStreamsPath, false), dataStreamsPath);
        UNIT_ASSERT(QueueUrlPathFromRequestTarget(dataStreamsPath).empty());
    }

    Y_UNIT_TEST(DataStreamsKeepsQueueShapedPath) {
        constexpr TStringBuf queueShaped = "/v1/5//Root/16/ExampleQueueName/16/ydb-sqs-consumer";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(queueShaped, true), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl(queueShaped, false),
            NKikimr::CanonizePath(TString{queueShaped}));
        UNIT_ASSERT_VALUES_UNEQUAL(ParseDatabasePathFromRequestUrl(queueShaped, false), "/Root");
    }

    Y_UNIT_TEST(RequestContextSelectsQueueParsingByApi) {
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        const NKikimrConfig::TServerlessProxyConfig config;

        const TString encodedSqs =
            "POST /v1/5/%2FRoot/16/ExampleQueueName/16/ydb-sqs-consumer HTTP/1.1\r\n"
            "Host: example.amazonaws.com\r\n"
            "X-Amz-Target: AmazonSQS.SendMessage\r\n"
            "Content-Type: application/x-amz-json-1.1\r\n"
            "\r\n";
        auto sqsRequest = MakeIntrusive<NHttp::THttpIncomingRequest>(
            encodedSqs, endpoint, NHttp::THttpConfig::SocketAddressType{});
        THttpRequestContext sqsContext(config, sqsRequest, {}, nullptr, nullptr);
        UNIT_ASSERT_VALUES_EQUAL(sqsContext.DatabasePath, "/Root");
        UNIT_ASSERT(sqsContext.Request->URL.Contains("%2F"));

        const TString dataStreams =
            "POST /v1/4/prod/5/queue/4/live HTTP/1.1\r\n"
            "Host: example.amazonaws.com\r\n"
            "X-Amz-Target: Kinesis_20131202.DescribeStream\r\n"
            "Content-Type: application/x-amz-json-1.1\r\n"
            "\r\n";
        auto streamsRequest = MakeIntrusive<NHttp::THttpIncomingRequest>(
            dataStreams, endpoint, NHttp::THttpConfig::SocketAddressType{});
        THttpRequestContext streamsContext(config, streamsRequest, {}, nullptr, nullptr);
        UNIT_ASSERT_VALUES_EQUAL(streamsContext.DatabasePath, "/v1/4/prod/5/queue/4/live");

        const TString streamsQueueShaped =
            "POST /v1/5//Root/16/ExampleQueueName/16/ydb-sqs-consumer HTTP/1.1\r\n"
            "Host: example.amazonaws.com\r\n"
            "X-Amz-Target: Kinesis_20131202.DescribeStream\r\n"
            "Content-Type: application/x-amz-json-1.1\r\n"
            "\r\n";
        auto shapedRequest = MakeIntrusive<NHttp::THttpIncomingRequest>(
            streamsQueueShaped, endpoint, NHttp::THttpConfig::SocketAddressType{});
        THttpRequestContext shapedContext(config, shapedRequest, {}, nullptr, nullptr);
        UNIT_ASSERT_VALUES_UNEQUAL(shapedContext.DatabasePath, "/Root");
        UNIT_ASSERT_VALUES_EQUAL(
            shapedContext.DatabasePath,
            NKikimr::CanonizePath(TString{"/v1/5//Root/16/ExampleQueueName/16/ydb-sqs-consumer"}));

        const TString queryBody = "Action=SendMessage&Version=2012-11-05&MessageBody=sample";
        const TString query = TStringBuilder()
            << "POST /v1/4/prod/5/queue/4/live HTTP/1.1\r\n"
            << "Host: example.amazonaws.com\r\n"
            << "Content-Type: application/x-www-form-urlencoded\r\n"
            << "Content-Length: " << queryBody.size() << "\r\n"
            << "\r\n"
            << queryBody;
        auto queryRequest = MakeIntrusive<NHttp::THttpIncomingRequest>(
            query, endpoint, NHttp::THttpConfig::SocketAddressType{});
        THttpRequestContext queryContext(config, queryRequest, {}, nullptr, nullptr);
        UNIT_ASSERT_VALUES_EQUAL(queryContext.ApiVersion, "AmazonSQS");
        UNIT_ASSERT_VALUES_EQUAL(queryContext.DatabasePath, "/v1/4/prod/5/queue/4/live");
    }
}
